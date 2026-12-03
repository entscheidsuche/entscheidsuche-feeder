import Axios from "axios";
import {ElasticUtil} from "./ElasticUtil";
import {EmbeddingClient} from "./EmbeddingClient";
import {errorInfo} from "./ErrorUtil";
import * as https from "https";
import fs from "fs";
import * as http from "http";

export type ImportStatus = {
    running: boolean,
    kind: 'import' | 'retry',
    reasonFilter?: string,
    copyDocument: boolean,
    indexMicroChunks: boolean,
    total: number,
    count: number,
    failed: number,
    failures: Array<ImportFailure>,
    startedAt: string,
    finishedAt?: string,
    docsPerMin: number,
    etaMin: number,
    error?: any
}

export type ImportFailure = {
    id: string,
    reason: string
}

export type RetryPlan = {
    all: Array<ImportFailure>,
    selectedIds: Array<string>
}

// AENDERUNG: neuer Typ fuer die Optionen von processDocument.
// WARUM: spider - damit die Existenzpruefung den Index des Spiders direkt lesen kann (aus der Queue bekannt).
// checkExists=false - der Import (/import, /import/retry) indexiert Dokumente aus dem Quellindex, die nicht
// zwingend im eigenen Hauptindex stehen; dort darf die Pruefung nicht greifen.
export type ProcessOptions = {
    spider?: string,
    checkExists?: boolean
}

export class ChunkProcessor {

    // AENDERUNG: neue Konstante.
    // WARUM: Obergrenze fuer den Neustart in processDocument, wenn der Chunker das Dokument waehrend des
    // Abrufs neu zerlegt hat (sonst waere bei dauernd wechselnder Zerlegung eine Endlosschleife moeglich).
    private static readonly MAX_VERSION_RESTARTS = 2;

    private chunkApiUrl: string;

    private elasticsearchHost: string;
    private elasticsearchUser: string;
    private elasticsearchPassword: string;

    private searchUrl: string;

    private agent : https.Agent;

    private noKeepAliveAgent : http.Agent;

    // Chunk files are many small HTTPS downloads from the same host; reusing connections saves a TLS handshake each.
    private chunkAgent : https.Agent;

    // Big chunks and micro chunks are embedded by different models, each served by its own vLLM instance.
    private bigEmbedder: EmbeddingClient;
    private microEmbedder: EmbeddingClient;
    readonly bigIndex: string;
    readonly microIndex: string;
    private readonly bigDims: number;
    private readonly microDims: number;
    private readonly fetchConcurrency: number;

    private elasticUtil: ElasticUtil;

    // AENDERUNG: neues Feld (aus ELASTICSEARCH_INDEX, wie im SpiderProcessor).
    // WARUM: Fuer die Existenzpruefung muss der Hauptindex eines Dokuments bekannt sein: <Praefix>-<spider>.
    private readonly documentIndexPrefix: string;

    private importStatus?: ImportStatus;
    // Failures of earlier runs that the current retry does not touch (not selected, or not yet attempted).
    private retainedFailures: Array<ImportFailure> = [];
    private readonly importFailedLog = `${process.env.IMPORT_FAILED_LOG || 'import-failed.jsonl'}`;
    private checkedImportIndices = new Set<string>();

    constructor() {
        this.chunkApiUrl = `${process.env.CHUNK_API_URL}`;
        this.elasticsearchHost = `${process.env.ELASTICSEARCH_HOST}`;
        this.elasticsearchUser = `${process.env.ELASTICSEARCH_USER}`;
        this.elasticsearchPassword = `${process.env.ELASTICSEARCH_PASSWORD}`;
        this.elasticUtil = new ElasticUtil();
        this.searchUrl = `${process.env.IMPORT_SEARCH_URL}`;
        this.agent = new https.Agent({
            ca: fs.readFileSync(`${process.env.ELASTICSEARCH_CERT_PATH}`),
            rejectUnauthorized: false
        });
        this.noKeepAliveAgent = new http.Agent({keepAlive: false});
        this.chunkAgent = new https.Agent({keepAlive: true, maxSockets: parseInt(`${process.env.CHUNK_FETCH_MAX_SOCKETS || 64}`)});
        this.bigEmbedder = new EmbeddingClient(`${process.env.EMBED_BIG_API_URL}`, `${process.env.EMBED_BIG_MODEL}`);
        this.microEmbedder = new EmbeddingClient(`${process.env.EMBED_MICRO_API_URL}`, `${process.env.EMBED_MICRO_MODEL}`);
        this.bigIndex = `${process.env.EMBED_BIG_INDEX}`;
        this.microIndex = `${process.env.EMBED_MICRO_INDEX}`;
        this.bigDims = parseInt(`${process.env.EMBED_BIG_DIMS || 4096}`);
        this.microDims = parseInt(`${process.env.EMBED_MICRO_DIMS || 1024}`);
        this.fetchConcurrency = parseInt(`${process.env.CHUNK_FETCH_CONCURRENCY || 16}`);
        this.documentIndexPrefix = `${process.env.ELASTICSEARCH_INDEX}`;
    }

    async ensureIndices(): Promise<void> {
        await this.createOrUpdateEmbeddingIndex(this.bigIndex);
        await this.createOrUpdateMicroChunkIndex(this.microIndex);
    }

    // Returns the time spent fetching the chunk metadata, in ms.
    async process(documentId: string): Promise<number> {
        const startTime = Date.now();
        const chunksMeta = await this.fetchChunkMetadata(documentId);
        const metaMs = Date.now() - startTime;
        await this.processChunks(chunksMeta, documentId);
        return metaMs;
    }

    // Indexes big chunks and micro chunks of a document, fetching its chunk metadata only once. Both passes
    // run in parallel: they use different vLLM servers, and the micro chunk downloads overlap with the
    // big chunk embedding. Returns the time spent fetching the chunk metadata, in ms.
    //
    // AENDERUNG: processDocument prueft jetzt, ob das Dokument im Hauptindex steht, raeumt nach dem Indexieren
    // die uebrigen Chunks des Dokuments ab und beginnt neu, wenn der Chunker inzwischen neu zerlegt hat.
    // WARUM: Die Chunk-IDs tragen seit der Chunker-Umstellung die Version der Zerlegung
    // (<dok>_<version>_C0001): aendert sich ein Dokument, bekommen alle seine Chunks neue IDs. Der Feeder
    // behandelt die IDs weiter als undurchsichtig und indexiert, was fehlt. Damit die alte Fassung nicht neben
    // der neuen im Index steht, muss er danach alles andere zu diesem Dokument loeschen. Die Einzelschritte
    // sind unten jeweils begruendet. Rueckgabe 0, wenn das Dokument uebersprungen wurde.
    async processDocument(documentId: string, options: ProcessOptions = {}): Promise<number> {
        // AENDERUNG: Existenzpruefung vor dem Indexieren.
        // WARUM: Ein Dokument kann geloescht worden sein, nachdem es in die Queue gestellt wurde. Seine Chunks
        // wuerde spaeter niemand mehr entfernen. Uebersprungen heisst "erledigt", nicht "fehlgeschlagen".
        const checkExists = options.checkExists !== false;
        if (checkExists && await this.documentIsGone(documentId, options.spider)) {
            console.log(`${documentId}: not in the main index, chunks not indexed`);
            return 0;
        }
        let metaMs = 0;
        // AENDERUNG: Schleife um Abruf und Indexieren.
        // WARUM: siehe Neustart unten (Chunker hat waehrend des Abrufs neu zerlegt).
        for (let restart = 0; ; restart++) {
            const startTime = Date.now();
            const chunksMeta = await this.fetchChunkMetadata(documentId);
            metaMs = Date.now() - startTime;
            // Wait for both passes even if one fails, so no work for this document is still running afterwards.
            // AENDERUNG: Die beiden Durchgaenge liefern jetzt die IDs der aktuellen Zerlegung (ids).
            // WARUM: Sie werden unten fuer das Aufraeumen gebraucht.
            const results = await Promise.all([
                this.processChunks(chunksMeta, documentId).then(ids => ({ok: true, ids, error: undefined as any}), error => ({ok: false, ids: [] as Array<string>, error})),
                this.processMicroChunks(chunksMeta, documentId).then(ids => ({ok: true, ids, error: undefined as any}), error => ({ok: false, ids: [] as Array<string>, error}))
            ]);
            const failed = results.find(result => !result.ok);
            if (failed) {
                // AENDERUNG: Neustart, wenn ein Chunk-Abruf mit 404 gescheitert ist (chunkGone, siehe fetchChunk).
                // WARUM: Der Chunker liefert nur die aktuelle Zerlegung. Hat er das Dokument zwischen dem Abruf
                // der Metadaten und dem Abruf der Texte neu zerlegt (z.B. weil die zweite Feeder-Instanz
                // angefragt hat), gibt es die IDs aus den Metadaten nicht mehr. Mit frischen Metadaten klappt es.
                if (results.some(result => result.error?.chunkGone) && restart < ChunkProcessor.MAX_VERSION_RESTARTS) {
                    console.log(`${documentId}: chunks were replaced by a newer version while fetching, starting over`);
                    continue;
                }
                throw failed.error;
            }
            // AENDERUNG: Aufraeumen nach einem vollstaendigen Durchgang.
            // WARUM: Alles, was zu diesem Dokument im Index steht und nicht zur eben indexierten Zerlegung
            // gehoert, ist veraltet: die vorige Version oder ueberzaehlige Chunks eines kuerzer gewordenen
            // Dokuments. Erst nach Erfolg beider Durchgaenge, damit bei einem Fehler die alte Fassung bleibt.
            // AENDERUNG: Refresh der Chunk-Indizes vor dem Aufraeumen, aber nur nach einem Neustart.
            // WARUM: Der abgebrochene Durchgang kann Chunks der ueberholten Zerlegung eben erst per _bulk (ohne
            // refresh) geschrieben haben. Fuer _delete_by_query waeren sie noch unsichtbar und blieben stehen.
            // Ohne Neustart stammen alle zu loeschenden Chunks aus frueheren Laeufen und sind laengst sichtbar;
            // ein Refresh pro Dokument waere dann unnoetige Last.
            if (restart > 0) {
                await this.elasticUtil.refresh(`${this.bigIndex},${this.microIndex}`);
            }
            await this.deleteOtherChunks(this.bigIndex, documentId, results[0].ids);
            await this.deleteOtherChunks(this.microIndex, documentId, results[1].ids);
            break;
        }
        // AENDERUNG: Existenzpruefung nach dem Indexieren.
        // WARUM: Wurde das Dokument geloescht, waehrend seine Chunks indexiert wurden, hat das Loeschen die
        // eben geschriebenen Chunks nicht erfasst. Sie werden hier wieder entfernt.
        if (checkExists && await this.documentIsGone(documentId, options.spider)) {
            console.log(`${documentId}: deleted while its chunks were indexed, removing them`);
            await this.deleteChunksOfDocuments([documentId]);
        }
        return metaMs;
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Existenzpruefung fuer processDocument und indexMicroChunks. True nur, wenn der Hauptindex gelesen
    // wurde und das Dokument nicht enthaelt. Scheitert die Pruefung selbst (Netz, Berechtigung), gilt das
    // Dokument als vorhanden: die Chunks geloeschter Dokumente entfernt der SpiderProcessor ohnehin bei jedem
    // Lauf wieder, waehrend zu Unrecht nicht indexierte Chunks einfach fehlen wuerden.
    private async documentIsGone(documentId: string, spider?: string): Promise<boolean> {
        try {
            if (spider) {
                return !await this.elasticUtil.documentExists(`${this.documentIndexPrefix}-${spider.toLowerCase()}`, documentId);
            }
            return !(await this.elasticUtil.idsInIndices(`${this.documentIndexPrefix}-*`, [documentId])).has(documentId);
        } catch (error) {
            console.log(`${documentId}: could not check the main index, assuming the document exists: ${JSON.stringify(errorInfo(error))}`);
            return false;
        }
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Loescht alle Chunks (gross und micro) der angegebenen Dokumente. Aufgerufen vom SpiderProcessor
    // fuer geloeschte Dokumente und oben fuer ein waehrend der Indexierung geloeschtes Dokument.
    // Rueckgabe: Zahl der geloeschten Chunks.
    async deleteChunksOfDocuments(documentIds: Array<string>): Promise<number> {
        if (documentIds.length === 0) {
            return 0;
        }
        // AENDERUNG: Refresh der beiden Chunk-Indizes vor dem Loeschen.
        // WARUM: _bulk schreibt ohne refresh. Chunks aus dem letzten Bulk-Request waeren fuer _delete_by_query
        // sonst evtl. noch unsichtbar und blieben stehen - gerade im Fall "Dokument waehrend der Indexierung
        // geloescht" (processDocument), wo die Chunks Millisekunden vorher geschrieben wurden.
        await this.elasticUtil.refresh(`${this.bigIndex},${this.microIndex}`);
        let deleted = 0;
        const batchSize = 1000;
        for (let start = 0; start < documentIds.length; start += batchSize) {
            const query = {terms: {documentId: documentIds.slice(start, start + batchSize)}};
            deleted += await this.elasticUtil.deleteByQuery(this.bigIndex, query);
            deleted += await this.elasticUtil.deleteByQuery(this.microIndex, query);
        }
        return deleted;
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Aufraeumen in processDocument - loescht die Chunks eines Dokuments, deren ID nicht in currentIds
    // steht. Ohne aktuelle IDs wird nichts geloescht: der Chunker liefert immer mindestens einen Chunk, eine
    // leere Liste deutet auf fehlerhafte Metadaten, und dann alles zu loeschen waere die falsche Reaktion.
    private async deleteOtherChunks(index: string, documentId: string, currentIds: Array<string>): Promise<void> {
        if (currentIds.length === 0) {
            console.log(`${documentId}: no current chunks for ${index}, other chunks not removed`);
            return;
        }
        const mustNot: Array<any> = [];
        const batchSize = 10000;
        for (let start = 0; start < currentIds.length; start += batchSize) {
            mustNot.push({ids: {values: currentIds.slice(start, start + batchSize)}});
        }
        const deleted = await this.elasticUtil.deleteByQuery(index, {
            bool: {
                filter: [{term: {documentId: documentId}}],
                must_not: mustNot
            }
        });
        if (deleted > 0) {
            console.log(`${documentId}: removed ${deleted} outdated chunks from ${index}`);
        }
    }

    // AENDERUNG: Rueckgabe sind jetzt die IDs aller grossen Chunks der aktuellen Zerlegung (bisher nichts).
    // WARUM: processDocument braucht sie fuer das Aufraeumen.
    async processChunks(chunksMeta: any, documentId: string): Promise<Array<string>> {
        try {
            const startTime = Date.now();
            if (!chunksMeta?.Chunks) {
                console.log(`${documentId}: no chunks`);
            }
            const chunks: Array<any> = (chunksMeta?.Chunks ?? []).map((chunk: any) => ({...chunk, id: ChunkProcessor.normalizeId(chunk.id)}));
            const currentIds = chunks.map(chunk => chunk.id as string);
            const existing = await this.elasticUtil.existingIds(this.bigIndex, currentIds);
            const missing = chunks.filter(chunk => !existing.has(chunk.id));
            if (missing.length === 0) {
                return currentIds;
            }
            const fetched = await this.mapWithConcurrency(missing, chunk => this.fetchChunk(chunk.url));
            const toEmbed = missing
                .map((chunk, i) => ({chunk, chunkData: fetched[i]}))
                .filter(entry => entry.chunkData && entry.chunkData.Chunktext);
            const endTimeFetch = Date.now();
            const embeddings = await this.bigEmbedder.embed(toEmbed.map(entry => entry.chunkData.Chunktext));
            const endTimeEmbed = Date.now();
            await this.elasticUtil.bulkIndex(this.bigIndex, toEmbed.map((entry, i) => ({
                id: entry.chunk.id,
                body: this.toBigDoc(embeddings[i], documentId, entry.chunkData)
            })));
            console.log(`${documentId}: ${toEmbed.length} chunks, fetch ${endTimeFetch - startTime} ms, ` +
                `embed ${endTimeEmbed - endTimeFetch} ms, index ${Date.now() - endTimeEmbed} ms`);
            return currentIds;
        }
        catch (error) {
            console.error(JSON.stringify(errorInfo(error)));
            throw error;
        }
    }

    async indexMicroChunks(documentId: string, chunkId?: string): Promise<void> {
        // AENDERUNG: Existenzpruefung.
        // WARUM: /indexMicroChunk wird von Oberflaeche und MCP-Server fuer Treffer ohne Micro-Chunks aufgerufen.
        // Ist das Dokument inzwischen geloescht, duerfen keine Micro-Chunks mehr angelegt werden. Der Aufruf
        // endet dann ohne Fehler; fuer den Aufrufer ist das ein Treffer ohne Auszug.
        if (await this.documentIsGone(documentId)) {
            console.log(`${documentId}: not in the main index, micro chunks not indexed`);
            return;
        }
        try {
            const startTimeFetch = Date.now();
            // AENDERUNG: 404 des Chunkers wird abgefangen.
            // WARUM: Kennt der Chunker das Dokument nicht mehr (z.B. gesperrt), ist nichts zu indexieren.
            // Bisher fuehrte das zu einem Fehler 500 an Oberflaeche bzw. MCP-Server.
            let chunksMeta;
            try {
                chunksMeta = await this.fetchChunkMetadata(documentId);
            } catch (error: any) {
                if (error?.status === 404) {
                    console.log(`${documentId}: unknown to the chunk api, micro chunks not indexed`);
                    return;
                }
                throw error;
            }
            const endTimeFetch = Date.now();
            console.log(`fetched chunkMeta in ${endTimeFetch - startTimeFetch} ms`);
            await this.processMicroChunks(chunksMeta, documentId, chunkId)
        }
        catch (error) {
            console.error(JSON.stringify(errorInfo(error)));
            throw error;
        }
    }

    // Embeds the micro chunks of all selected big chunks of a document together, so they are sent in
    // as few embedding requests as possible.
    // AENDERUNG: Rueckgabe sind jetzt die IDs der ausgewaehlten Micro-Chunks (bisher nichts).
    // WARUM: processDocument braucht sie fuer das Aufraeumen.
    async processMicroChunks(chunksMeta: any, documentId: string, chunkId?: string): Promise<Array<string>> {
        try {
            const startTime = Date.now();
            const microChunks: Array<{meta: any, id: string, chunkId: string}> = [];
            for (const chunk of chunksMeta?.Chunks ?? []) {
                const normalizedChunkId = ChunkProcessor.normalizeId(chunk.id);
                if (chunkId && chunkId !== normalizedChunkId) {
                    continue;
                }
                for (const microChunk of chunk.MicroChunks ?? []) {
                    microChunks.push({meta: microChunk, id: ChunkProcessor.normalizeId(microChunk.id), chunkId: normalizedChunkId});
                }
            }
            const currentIds = microChunks.map(microChunk => microChunk.id);
            const existing = await this.elasticUtil.existingIds(this.microIndex, currentIds);
            const missing = microChunks.filter(microChunk => !existing.has(microChunk.id));
            if (missing.length === 0) {
                return currentIds;
            }
            const texts = await this.mapWithConcurrency(missing, microChunk => this.fetchChunk(microChunk.meta.url, true));
            const toEmbed = missing
                .map((microChunk, i) => ({microChunk, chunkText: texts[i]}))
                .filter(entry => entry.chunkText);
            const endTimeFetch = Date.now();
            const embeddings = await this.microEmbedder.embed(toEmbed.map(entry => entry.chunkText));
            const endTimeEmbed = Date.now();
            await this.elasticUtil.bulkIndex(this.microIndex, toEmbed.map((entry, i) => ({
                id: entry.microChunk.id,
                body: this.toMicroDoc(entry.microChunk.meta, embeddings[i], documentId, entry.chunkText, entry.microChunk.chunkId)
            })));
            console.log(`${documentId}: ${toEmbed.length} micro chunks, fetch ${endTimeFetch - startTime} ms, ` +
                `embed ${endTimeEmbed - endTimeFetch} ms, index ${Date.now() - endTimeEmbed} ms`);
            return currentIds;
        }
        catch (error) {
            console.error(JSON.stringify(errorInfo(error)));
            throw error;
        }
    }

    private static normalizeId(id: string): string {
        return id.replaceAll("/", "_");
    }

    // Like Promise.all over items.map(fn), but with at most limit (default fetchConcurrency) calls in flight.
    private async mapWithConcurrency<T, R>(items: Array<T>, fn: (item: T) => Promise<R>, limit: number = this.fetchConcurrency): Promise<Array<R>> {
        const results: Array<R> = new Array(items.length);
        let next = 0;
        const worker = async () => {
            while (next < items.length) {
                const i = next++;
                results[i] = await fn(items[i]);
            }
        };
        await Promise.all(Array.from({length: Math.min(limit, items.length)}, worker));
        return results;
    }

    async fetchChunkMetadata(dokid: string): Promise<any> {
        let responseData;
        await this.withRetry(`fetching chunk metadata for ${dokid}`, () => Axios.get(this.chunkApiUrl, {
            params: {
               dokid
            },
            timeout: 120000,
            httpAgent: this.noKeepAliveAgent
        }), 3, ChunkProcessor.isTransientChunkApiError).then((response) => {
            responseData = response.data;
        }).catch((error) => {
            const info = errorInfo(error);
            console.log(`failed to fetch chunk metadata for ${dokid}: ${JSON.stringify(info)}`);
            throw info;
        });
        return responseData;
    }

    // Big chunks are JSON; micro chunks are plain text and must be fetched as text. Axios otherwise
    // JSON-parses any response that looks like JSON, e.g. a micro chunk " 8\n" (a page number) becomes the number 8.
    async fetchChunk(url: string, asText: boolean = false): Promise<any> {
        let responseData;
        const config: any = {
            timeout: 120000,
            httpAgent: this.noKeepAliveAgent,
            httpsAgent: this.chunkAgent
        };
        if (asText) {
            config.responseType = 'text';
            config.transformResponse = [(data: any) => data];
        }
        await this.withRetry(`fetching chunk ${url}`, () => Axios.get(url, config))
            .then((response) => {
                responseData = response.data;
            })
            .catch((error) => {
                const info = errorInfo(error);
                console.log(`failed to fetch chunk ${url}: ${JSON.stringify(info)}`);
                // AENDERUNG: 404 beim Abruf eines Chunks wird am Fehler markiert.
                // WARUM: Der Chunker liefert nur die aktuelle Zerlegung. 404 fuer einen Chunk, den er eben
                // noch aufgelistet hat, heisst: das Dokument wurde dazwischen neu zerlegt. processDocument
                // erkennt das an dieser Markierung und beginnt mit frischen Metadaten neu.
                if (info.status === 404) {
                    info.chunkGone = true;
                }
                throw info;
            });
        return responseData;

    }

    async createOrUpdateEmbeddingIndex(name: string): Promise<any> {
        try {
            const properties = {
                "properties": {
                    "documentId": {
                        "type": "keyword"
                    },
                    "embedding": {
                        "type": "dense_vector",
                        "dims": this.bigDims,
                        "index": true,
                        "similarity": "cosine",
                    },
                    "chunkText": {
                        "type": "text",
                    },
                    "scrapyJob" : {
                        "type": "keyword",
                    },
                    "timeStamp": {
                        "type": "date"
                    },
                    "language" : {
                        "type": "keyword",
                    },
                    "date" : {
                        "type": "date",
                    },
                    "scrapeDate" : {
                        "type": "date",
                    },
                    "spider": {
                        "type": "keyword",
                    },
                    "signature" : {
                        "type": "keyword",
                    },
                    "pdf" : {
                        "type": "object",
                    },
                    "html" : {
                        "type": "object",
                    },
                    "num": {
                        "type": "keyword",
                    },
                    "headline": {
                        "type": "object",
                    },
                    "metadata" : {
                        "type": "object",
                    },
                    "abstract" : {
                        "type": "object",
                    },
                    "checkSum" : {
                        "type": "text",
                    },
                    "hierarchy" : {
                        "type": "keyword",
                    }
                }
            }
            const mapping = {
                "mappings": properties,
            }
            if (!await this.elasticUtil.existsIndex(name))
                return await this.elasticUtil.createIndex(name, mapping);
            else {
                return await this.elasticUtil.updateIndex(name, properties);
            }
        }
        catch (error) {
            console.error(JSON.stringify(errorInfo(error)));
        }

    }


    async createOrUpdateMicroChunkIndex(name: string): Promise<any> {
        try {
            const properties = {
                "properties": {
                    "documentId": {
                        "type": "keyword"
                    },
                    "embedding": {
                        "type": "dense_vector",
                        "dims": this.microDims,
                        "index": true,
                        "similarity": "cosine",
                    },
                    "chunkText": {
                        "type": "text",
                    },
                    "offset": {
                        "type": "integer",
                    },
                    "len": {
                        "type": "integer",
                    },
                    "chunkId": {
                        "type": "keyword"
                    }
                }
            }
            const mapping = {
                "mappings": properties,
            }
            if (!await this.elasticUtil.existsIndex(name))
                return await this.elasticUtil.createIndex(name, mapping);
            else {
                return await this.elasticUtil.updateIndex(name, properties);
            }
        }
        catch (error) {
            console.error(JSON.stringify(errorInfo(error)));
        }
    }


    // The chunk API uses "0000-00-00" (or partial dates like "2015-00-00") for unknown dates, which
    // Elasticsearch rejects. Those are left out, as DocumentBuilder does for the main documents.
    static validDate(value?: string): string | undefined {
        const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(value ?? '');
        if (!match) {
            return undefined;
        }
        const [year, month, day] = match.slice(1).map(val => parseInt(val, 10));
        const date = new Date(Date.UTC(year, month - 1, day));
        const valid = year > 0 && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
        return valid ? value : undefined;
    }

    // Parses "dd.mm.yyyy hh:mm:ss" (UTC) as delivered in the chunk's "Zeit UTC" field.
    convertDateString(value?: string): Date | undefined {
        const match = /^(\d{1,2})\.(\d{1,2})\.(\d{4}) (\d{1,2}):(\d{2}):(\d{2})/.exec(value ?? '');
        if (!match) {
            return undefined;
        }
        const [day, month, year, hours, minutes, seconds] = match.slice(1).map(val => parseInt(val, 10));
        return new Date(Date.UTC(year, month - 1, day, hours, minutes, seconds));
    }

    toBigDoc(embedding: Array<number>, documentId: string, chunkData: any): any {
        return {
            embedding: embedding,
            documentId: documentId,
            chunkText: chunkData['Chunktext'],
            scrapyJob: chunkData['ScrapyJob'],
            timeStamp: this.convertDateString(chunkData['Zeit UTC']),
            language: chunkData['Sprache'],
            date: ChunkProcessor.validDate(chunkData['Datum']),
            spider: chunkData['Spider'],
            signature: chunkData['Signatur'],
            pdf: chunkData['PDF'],
            html: chunkData['HTML'],
            num: chunkData['Num'],
            headline: chunkData['Kopfzeile'],
            metadata: chunkData['Meta'],
            abstract: chunkData['Abstract'],
            checkSum: chunkData['Checksum'],
            scrape: ChunkProcessor.validDate(chunkData['Scrapedate']),
            hierarchy: this.buildHierarchy(chunkData['Signatur']),
        };
    }

    buildHierarchy(signature: string): string[] {
        const parts = signature.split("_");
        let result: string[] = [];
        for (let i = 0; i < parts.length; i++) {
            let part = parts[0];
            for (let j = 1; j <= i; j++) {
                part += "_" + parts[j];
            }
            result.push(part);
        }
        return result;
    }

    toMicroDoc(microChunkMeta: any, embedding: Array<number>, documentId: string, chunkText: string, chunkId: string): any {
        return {
            embedding: embedding,
            documentId: documentId,
            chunkText: chunkText,
            offset: microChunkMeta.offset,
            len: microChunkMeta.len,
            chunkId: chunkId
        };
    }

    isImportRunning(): boolean {
        return this.importStatus?.running ?? false;
    }

    // Status with a summary of the failures; the full list is at getImportFailures() (GET /import/failed).
    getImportStatus(): any {
        if (this.importStatus === undefined) {
            return undefined;
        }
        const {failures: runFailures, ...status} = this.importStatus;
        const failures = this.getImportFailures() ?? [];
        return {
            ...status,
            failuresByReason: ChunkProcessor.countBy(failures, failure => ChunkProcessor.reasonGroup(failure.reason), 20),
            failuresBySpider: ChunkProcessor.countBy(failures, failure => failure.id.split('_').slice(0, 2).join('_')),
            failedIdsSample: failures.slice(0, 20).map(failure => failure.id),
            failedList: 'GET /import/failed (all failures with reasons), GET /import/failed?format=ids (ids only)',
            failedLog: this.importFailedLog
        };
    }

    getImportFailures(): Array<ImportFailure> | undefined {
        if (this.importStatus === undefined) {
            return undefined;
        }
        return [...this.retainedFailures, ...this.importStatus.failures];
    }

    // The known failures: from the last run since the feeder started, otherwise (after a restart) from the
    // failure log. Broken lines in the log are skipped.
    private async loadFailures(): Promise<Array<ImportFailure>> {
        const inMemory = this.getImportFailures();
        if (inMemory !== undefined) {
            return inMemory;
        }
        const content = await fs.promises.readFile(this.importFailedLog, 'utf-8').catch(err => {
            if (err.code === 'ENOENT') {
                return '';
            }
            throw err;
        });
        const failures: Array<ImportFailure> = [];
        for (const line of content.split('\n')) {
            if (line.trim() === '') {
                continue;
            }
            try {
                const failure = JSON.parse(line);
                if (typeof failure.id === 'string') {
                    failures.push({id: failure.id, reason: `${failure.reason ?? ''}`});
                }
            } catch {
                console.log(`skipping broken line in ${this.importFailedLog}: ${line.slice(0, 200)}`);
            }
        }
        return failures;
    }

    // Selects the failures whose reason contains the given text (case-insensitive), or all without a reason.
    async planRetry(reason?: string): Promise<RetryPlan> {
        const all = await this.loadFailures();
        const needle = reason?.toLowerCase();
        const selected = all.filter(failure => needle === undefined || failure.reason.toLowerCase().includes(needle));
        return {all, selectedIds: Array.from(new Set(selected.map(failure => failure.id)))};
    }

    // Retries the documents of a RetryPlan like the import does. Documents that succeed drop out of the failure
    // list; those that fail again keep their new reason. The failure log is rewritten with the result at the end.
    public async retryFailed(plan: RetryPlan, reason?: string, copyDocument?: boolean, indexMicroChunks?: boolean): Promise<void> {
        if (this.isImportRunning()) {
            throw new Error('an import is already running');
        }
        const previous = this.importStatus;
        const copy = copyDocument ?? previous?.copyDocument ?? false;
        const micro = indexMicroChunks ?? previous?.indexMicroChunks ?? true;
        const concurrency = parseInt(`${process.env.IMPORT_CONCURRENCY || 12}`);
        const selected = new Set(plan.selectedIds);
        const notSelected = plan.all.filter(failure => !selected.has(failure.id));
        const status: ImportStatus = {
            running: true, kind: 'retry', reasonFilter: reason, copyDocument: copy, indexMicroChunks: micro,
            total: plan.selectedIds.length, count: 0, failed: 0, failures: [],
            startedAt: new Date().toISOString(), docsPerMin: 0, etaMin: 0
        };
        // Until a document is attempted, its old failure stays in the list.
        let untried = plan.all.filter(failure => selected.has(failure.id));
        this.retainedFailures = [...notSelected, ...untried];
        this.importStatus = status;
        const startTime = Date.now();
        console.log(`${new Date().toISOString()} retry started: ${status.total} failed documents` +
            (reason ? ` with reason matching "${reason}"` : '') + ` (copyDocument ${copy}, indexMicroChunks ${micro})`);
        try {
            const batchSize = 100;
            for (let start = 0; start < plan.selectedIds.length; start += batchSize) {
                const ids = plan.selectedIds.slice(start, start + batchSize);
                // The import needs each document's index and source (for copyDocument); the same id may exist
                // in several indices, the first hit is used.
                const response = await this.withRetry('retry search', () => Axios.post(this.searchUrl + 'entscheidsuche.v2*/_search', {
                    query: {ids: {values: ids}},
                    size: ids.length * 3
                }, {
                    maxContentLength: Infinity,
                    maxBodyLength: Infinity,
                    httpsAgent: this.agent
                }).then(resp => resp.data));
                const hits = new Map<string, any>();
                for (const hit of response.hits.hits) {
                    if (!hits.has(hit._id)) {
                        hits.set(hit._id, hit);
                    }
                }
                const attempted = new Set(ids);
                untried = untried.filter(failure => !attempted.has(failure.id));
                this.retainedFailures = [...notSelected, ...untried];
                for (const id of ids.filter(id => !hits.has(id))) {
                    status.count++;
                    status.failed++;
                    status.failures.push({id, reason: 'not found in source index'});
                }
                await this.mapWithConcurrency(Array.from(hits.values()), hit => this.importHit(hit, copy, micro, status, false), concurrency);
                this.updateImportProgress(status, startTime);
            }
        } catch (error) {
            status.error = errorInfo(error);
            console.error(`retry aborted after ${status.count}/${status.total} documents: ${JSON.stringify(status.error)}`);
        } finally {
            status.running = false;
            status.finishedAt = new Date().toISOString();
            const failures = this.getImportFailures() ?? [];
            await this.rewriteImportFailedLog(failures);
            const elapsedMin = ((Date.now() - startTime) / 60000).toFixed(1);
            const topReasons = Object.entries(ChunkProcessor.countBy(status.failures, failure => ChunkProcessor.reasonGroup(failure.reason), 5))
                .map(([group, count]) => `${count}x ${group}`).join('; ');
            console.log(`${new Date().toISOString()} retry finished: ${status.count}/${status.total} documents retried, ` +
                `${status.count - status.failed} succeeded, ${status.failed} failed again, ${elapsedMin} min` +
                (status.failed > 0 ? `. Most frequent reasons: ${topReasons}` : '') +
                `. ${failures.length} failures remain in ${this.importFailedLog}`);
        }
    }

    // Replaces the failure log; written to a temporary file first, so a crash never leaves a partial log.
    private async rewriteImportFailedLog(failures: Array<ImportFailure>): Promise<void> {
        const tmp = `${this.importFailedLog}.tmp`;
        try {
            await fs.promises.writeFile(tmp, failures.map(failure => JSON.stringify(failure) + '\n').join(''));
            await fs.promises.rename(tmp, this.importFailedLog);
        } catch (err: any) {
            console.log(`could not rewrite ${this.importFailedLog}: ${err.message}`);
        }
    }

    // Short, readable reason for a failed document, from the error the import caught.
    private static failureReason(err: any): string {
        const info = errorInfo(err);
        const detail = info.response?.detail ?? info.response?.error?.reason ?? info.response?.error?.message
            ?? info.failed?.[0]?.error?.reason ?? info.message ?? JSON.stringify(info);
        const text = typeof detail === 'string' ? detail : JSON.stringify(detail);
        return ((info.status ? `${info.status}: ` : '') + text).slice(0, 300);
    }

    // Reasons with document-specific parts (paths, URLs, ids, positions) removed, so equal causes group together.
    private static reasonGroup(reason: string): string {
        return reason
            .replace(/(https?:\/\/|\/)[^\s"',)]+/g, '<path>')
            .replace(/id '[^']*'/g, "id <id>")
            .replace(/\[\d+:\d+\]\s*/g, '');
    }

    // Counts of items per key, most frequent first (optionally only the top n).
    private static countBy<T>(items: Array<T>, key: (item: T) => string, top?: number): {[key: string]: number} {
        const counts = new Map<string, number>();
        for (const item of items) {
            const k = key(item);
            counts.set(k, (counts.get(k) ?? 0) + 1);
        }
        const sorted = Array.from(counts.entries()).sort((a, b) => b[1] - a[1]);
        const result: {[key: string]: number} = {};
        for (const [k, count] of top === undefined ? sorted : sorted.slice(0, top)) {
            result[k] = count;
        }
        return result;
    }

    // Moves the failure log of a previous import aside, so each import starts with an empty one.
    private async rotateImportFailedLog(): Promise<void> {
        try {
            const stat = await fs.promises.stat(this.importFailedLog);
            const stamp = stat.mtime.toISOString().replace(/[:.]/g, '-');
            await fs.promises.rename(this.importFailedLog, this.importFailedLog.replace(/\.jsonl$/, '') + `.${stamp}.jsonl`);
        } catch (err: any) {
            if (err.code !== 'ENOENT') {
                console.log(`could not rotate ${this.importFailedLog}: ${err.message}`);
            }
        }
    }

    public async importAll(copyDocument: boolean, indexMicroChunks: boolean): Promise<void> {
        if (this.isImportRunning()) {
            throw new Error('an import is already running');
        }
        const pageSize = parseInt(`${process.env.IMPORT_PAGE_SIZE || 20}`);
        const keepAlive = `${process.env.IMPORT_SCROLL_KEEPALIVE || '60m'}`;
        const concurrency = parseInt(`${process.env.IMPORT_CONCURRENCY || 12}`);
        const status: ImportStatus = {
            running: true, kind: 'import', copyDocument, indexMicroChunks, total: 0, count: 0, failed: 0, failures: [],
            startedAt: new Date().toISOString(), docsPerMin: 0, etaMin: 0
        };
        this.importStatus = status;
        this.retainedFailures = [];
        await this.rotateImportFailedLog();
        const startTime = Date.now();
        let scrollId: string | undefined;
        try {
            let response = await this.withRetry('import search', () => Axios.post(
                this.searchUrl + `entscheidsuche.v2*/_search?scroll=${keepAlive}`, {
                    query: {match_all: {}},
                    size: pageSize,
                    // _doc is the cheapest order for scrolling.
                    sort: ["_doc"],
                    // Without this, hits.total is capped at 10000 and the progress total is wrong.
                    track_total_hits: true
                }, {
                    maxContentLength: Infinity,
                    maxBodyLength: Infinity,
                    httpsAgent: this.agent
                }).then(resp => resp.data));
            scrollId = response._scroll_id;
            status.total = response.hits.total.value;
            console.log(`${new Date().toISOString()} import started: ${status.total} documents ` +
                `(copyDocument ${copyDocument}, indexMicroChunks ${indexMicroChunks}, concurrency ${concurrency})`);
            // A pool of workers takes documents from a shared queue, so a slow document never holds up the
            // others. The next scroll page is fetched in the background before the queue runs dry.
            const queue: Array<any> = [...response.hits.hits];
            let exhausted = queue.length === 0;
            let pageError: any;
            let pageFetch: Promise<void> | undefined;
            const fetchNextPage = (): Promise<void> => {
                if (pageFetch === undefined) {
                    pageFetch = (async () => {
                        try {
                            this.updateImportProgress(status, startTime);
                            const page = await this.withRetry('import scroll', () => Axios.post(this.searchUrl + '_search/scroll', {
                                scroll_id: scrollId,
                                scroll: keepAlive
                            }, {
                                maxContentLength: Infinity,
                                maxBodyLength: Infinity,
                                httpsAgent: this.agent
                            }).then(resp => resp.data));
                            scrollId = page._scroll_id;
                            if (page.hits.hits.length === 0) {
                                exhausted = true;
                            } else {
                                queue.push(...page.hits.hits);
                            }
                        } catch (error) {
                            // Stop fetching; the workers finish the documents already queued.
                            pageError = error;
                            exhausted = true;
                        } finally {
                            pageFetch = undefined;
                        }
                    })();
                }
                return pageFetch;
            };
            const worker = async () => {
                while (true) {
                    if (!exhausted && queue.length < pageSize) {
                        const fetching = fetchNextPage();
                        if (queue.length === 0) {
                            await fetching;
                        }
                    }
                    const hit = queue.shift();
                    if (hit === undefined) {
                        if (exhausted) {
                            return;
                        }
                        continue;
                    }
                    await this.importHit(hit, copyDocument, indexMicroChunks, status);
                }
            };
            await Promise.all(Array.from({length: concurrency}, worker));
            this.updateImportProgress(status, startTime);
            if (pageError !== undefined) {
                throw pageError;
            }
        } catch (error) {
            status.error = errorInfo(error);
            console.error(`import aborted after ${status.count}/${status.total} documents: ${JSON.stringify(status.error)}`);
        } finally {
            status.running = false;
            status.finishedAt = new Date().toISOString();
            if (scrollId !== undefined) {
                await this.clearScroll(scrollId);
            }
            const elapsedMin = ((Date.now() - startTime) / 60000).toFixed(1);
            const topReasons = Object.entries(ChunkProcessor.countBy(status.failures, failure => ChunkProcessor.reasonGroup(failure.reason), 5))
                .map(([reason, count]) => `${count}x ${reason}`).join('; ');
            console.log(`${new Date().toISOString()} import finished: ${status.count}/${status.total} documents processed, ` +
                `${status.failed} failed, ${elapsedMin} min` +
                (status.failed > 0 ? `. Most frequent reasons: ${topReasons}. All failures: ${this.importFailedLog}` : ''));
        }
    }

    // appendToLog: write a failure to the failure log right away (import). A retry rewrites the log at the end instead.
    private async importHit(hit: any, copyDocument: boolean, indexMicroChunks: boolean, status: ImportStatus, appendToLog: boolean = true): Promise<void> {
        const docStart = Date.now();
        try {
            if (copyDocument) await this.processImportHits(hit)
            // AENDERUNG: processDocument wird mit checkExists=false aufgerufen.
            // WARUM: Die Dokumente des Imports kommen aus dem Quellindex und stehen (ohne copyDocument) nicht
            // zwingend im eigenen Hauptindex. Die Existenzpruefung wuerde sie sonst alle ueberspringen.
            const metaMs = indexMicroChunks ? await this.processDocument(hit._id, {checkExists: false}) : await this.process(hit._id);
            status.count++;
            console.log(`import ${status.count}/${status.total}: ${hit._id} done in ${Date.now() - docStart} ms (meta ${metaMs} ms)`);
        }
        catch (err) {
            status.count++;
            status.failed++;
            const failure: ImportFailure = {id: hit._id, reason: ChunkProcessor.failureReason(err)};
            status.failures.push(failure);
            console.error(`import ${status.count}/${status.total}: ${hit._id} failed after ${Date.now() - docStart} ms: ${JSON.stringify(errorInfo(err))}`);
            if (!appendToLog) {
                return;
            }
            // Kept on disk too, so the list survives a restart of the feeder.
            await fs.promises.appendFile(this.importFailedLog, JSON.stringify(failure) + '\n')
                .catch(appendErr => console.log(`could not write to ${this.importFailedLog}: ${appendErr.message}`));
        }
    }

    private updateImportProgress(status: ImportStatus, startTime: number): void {
        const elapsedMs = Date.now() - startTime;
        status.docsPerMin = status.count / (elapsedMs / 60000);
        status.etaMin = status.docsPerMin > 0 ? (status.total - status.count) / status.docsPerMin : 0;
        const percent = status.total > 0 ? (100 * status.count / status.total).toFixed(1) : '100.0';
        console.log(`${new Date().toISOString()} import progress: ${status.count}/${status.total} (${percent}%), ` +
            `${status.failed} failed, ${status.docsPerMin.toFixed(1)} docs/min, ` +
            `elapsed ${(elapsedMs / 60000).toFixed(1)} min, ETA ${status.etaMin.toFixed(1)} min`);
    }

    // Retries transient failures (connection errors, 5xx) so a single hiccup does not end a long import.
    private async withRetry<T>(what: string, fn: () => Promise<T>, maxRetries: number = 3,
                               isRetryable: (err: any) => boolean = ChunkProcessor.isTransientError): Promise<T> {
        for (let attempt = 0; ; attempt++) {
            try {
                return await fn();
            } catch (err: any) {
                if (!isRetryable(err) || attempt >= maxRetries) {
                    throw err;
                }
                const delayMs = 2000 * Math.pow(2, attempt);
                console.log(`${what} failed (${err.message}), retrying in ${delayMs} ms`);
                await new Promise(resolve => setTimeout(resolve, delayMs));
            }
        }
    }

    // Connection problems and 5xx responses.
    private static isTransientError(err: any): boolean {
        const status = err.response?.status;
        return status === undefined || status >= 500;
    }

    // The chunk API answers 500 both for permanent problems (e.g. "trafilatura failed to extract meaningful
    // text") and for temporary ones, such as a read timeout while it fetches the document from
    // entscheidsuche.ch. Only the temporary ones are worth retrying.
    private static isTransientChunkApiError(err: any): boolean {
        const status = err.response?.status;
        if (status === undefined || status === 502 || status === 503 || status === 504) {
            return true;
        }
        const detail = JSON.stringify(err.response?.data ?? '');
        return status === 500 && /timed? ?out|timeout|connection|temporar/i.test(detail);
    }

    private async clearScroll(scrollId: string): Promise<void> {
        await Axios.delete(this.searchUrl + '_search/scroll', {
            data: {scroll_id: scrollId},
            httpsAgent: this.agent
        }).catch(err => console.log(`failed to clear import scroll: ${err.message}`));
    }

    //Importing data to Test-ElasticSearch
    private async processImportHits(hit: any){
        if (!this.checkedImportIndices.has(hit._index)) {
            if (!await this.elasticUtil.existsIndex(hit._index)){
                await this.createDocIndex(hit._index);
            }
            this.checkedImportIndices.add(hit._index);
        }
        const resp = await Axios.put(
            `${this.elasticsearchHost}/${hit._index}/_doc/${hit._id}`,
            hit._source,
            {
                httpsAgent: this.agent,
                auth: {
                    username: this.elasticsearchUser,
                    password: this.elasticsearchPassword
                }
            }
        );
        return resp.data;
    }

    private async createDocIndex(name: string) {
        return await this.elasticUtil.createIndex(name,{
            "mappings": {
                "dynamic": "true",
                "dynamic_date_formats": [
                    "strict_date_optional_time",
                    "yyyy/MM/dd HH:mm:ss Z||yyyy/MM/dd Z"
                ],
                "dynamic_templates": [],
                "date_detection": true,
                "numeric_detection": false,
                "properties": {
                    "abstract": {
                        "properties": {
                            "de": {
                                "type": "text"
                            },
                            "fr": {
                                "type": "text"
                            },
                            "it": {
                                "type": "text"
                            }
                        }
                    },
                    "attachment": {
                        "properties": {
                            "author": {
                                "type": "text"
                            },
                            "content": {
                                "type": "text",
                                "store": true
                            },
                            "content_length": {
                                "type": "long"
                            },
                            "content_type": {
                                "type": "keyword"
                            },
                            "content_url": {
                                "type": "keyword"
                            },
                            "date": {
                                "type": "date"
                            },
                            "language": {
                                "type": "keyword"
                            },
                            "source": {
                                "type": "keyword"
                            },
                            "title": {
                                "type": "text"
                            }
                        }
                    },
                    "canton": {
                        "type": "keyword"
                    },
                    "date": {
                        "type": "date"
                    },
                    "hierarchy": {
                        "type": "keyword"
                    },
                    "id": {
                        "type": "keyword"
                    },
                    "meta": {
                        "properties": {
                            "de": {
                                "type": "text"
                            },
                            "fr": {
                                "type": "text"
                            },
                            "it": {
                                "type": "text"
                            }
                        }
                    },
                    "reference": {
                        "type": "keyword"
                    },
                    "scrapedate": {
                        "type": "date"
                    },
                    "source": {
                        "type": "keyword"
                    },
                    "title": {
                        "dynamic": "true",
                        "properties": {
                            "de": {
                                "type": "text"
                            },
                            "fr": {
                                "type": "text"
                            },
                            "it": {
                                "type": "text"
                            }
                        }
                    }
                }
            }
        })
    }

}