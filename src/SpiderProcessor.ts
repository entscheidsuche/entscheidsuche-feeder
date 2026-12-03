import { ELDocument, SpiderDictionary, SpiderFiles, SpiderFileStatus, SpiderUpdate } from "./Model";
import { DocumentBuilder } from "./DocumentBuilder";
import Axios from "axios"
import {ChunkQueue} from "./ChunkQueue";
// AENDERUNG: drei zusaetzliche Importe.
// WARUM: fuer das Loeschen der Chunks geloeschter Dokumente (siehe deleteChunksOfDeletedDocuments).
import {ChunkProcessor} from "./ChunkProcessor";
import {ElasticUtil} from "./ElasticUtil";
import {errorInfo} from "./ErrorUtil";
import https from "https";
import fs from "fs";
import { serializeError } from "serialize-error";

export class SpiderProcessor {

    private parallel: number = 1;
    private documentBuilder: DocumentBuilder;
    private chunkQueue: ChunkQueue;
    // AENDERUNG: zwei neue Felder.
    // WARUM: Der ChunkProcessor loescht die Chunks, ElasticUtil sucht IDs ueber mehrere Indizes. Beide sind
    // nur gesetzt, wenn ein ChunkProcessor uebergeben wurde; eine Instanz ohne Chunks loescht auch keine.
    private chunkProcessor?: ChunkProcessor;
    private elasticUtil?: ElasticUtil;
    private elasticsearchHost: string;
    private readonly elasticsearchIndex: string;
    private elasticsearchUser: string;
    private elasticsearchPassword: string;
    private agent : https.Agent;

    // AENDERUNG: zweiter, optionaler Parameter chunkProcessor (siehe Felder oben).
    constructor(chunkQueue?: ChunkQueue, chunkProcessor?: ChunkProcessor) {
        this.documentBuilder = new DocumentBuilder();
        this.chunkQueue = chunkQueue ?? new ChunkQueue();
        this.chunkProcessor = chunkProcessor;
        if (chunkProcessor !== undefined) {
            this.elasticUtil = new ElasticUtil();
        }
        this.elasticsearchHost = `${process.env.ELASTICSEARCH_HOST}`;
        this.elasticsearchIndex = `${process.env.ELASTICSEARCH_INDEX}`;
        this.elasticsearchUser = `${process.env.ELASTICSEARCH_USER}`;
        this.elasticsearchPassword = `${process.env.ELASTICSEARCH_PASSWORD}`;
        this.agent = new https.Agent({
            ca: fs.readFileSync(`${process.env.ELASTICSEARCH_CERT_PATH}`),
            rejectUnauthorized: false
        });
    }

    async process(spiderUpdate: SpiderUpdate): Promise<void> {
        const index = this.getIndex(spiderUpdate);
        const dropIndex = spiderUpdate.jobtyp === 'neu'
        // AENDERUNG: Vor der Verarbeitung werden die Chunks geloeschter Dokumente entfernt.
        // WARUM: Bisher wurde bei nicht_mehr_da nur das Hauptdokument geloescht, die Chunks blieben im Index
        // und wurden weiter gefunden. Beim Neuaufbau (jobtyp 'neu') blieben die Chunks aller nicht wieder
        // gelieferten Dokumente stehen. Einzelheiten bei den beiden Funktionen.
        await this.deleteChunksOfDeletedDocuments(index, spiderUpdate);
        if (dropIndex) {
            await this.deleteChunksOfDroppedDocuments(index, spiderUpdate);
        }
        return this.fetchExistingSpider(spiderUpdate.spider, index, dropIndex)
            .then(spiderDictionary => SpiderProcessor.filterSpiderFiles(spiderDictionary, spiderUpdate).reverse())
            .then(spiderFilesList => this.processFiles(index, spiderUpdate, spiderFilesList))
            .then(() => this.chunkQueue.finishEnqueue(spiderUpdate));
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Entfernt die Chunks und die offenen Chunk-Jobs aller Dokumente, die der Vollbestand als
    // nicht_mehr_da fuehrt. Das laeuft bei JEDEM Lauf und haengt bewusst nicht davon ab, ob das Hauptdokument
    // noch im Index steht (das Hauptdokument selbst wird in filterSpiderFiles nur geloescht, solange es da
    // ist): die Chunks koennen spaeter indexiert worden sein, das Loeschtool kann das Hauptdokument schon
    // entfernt haben, oder ein frueherer Loeschversuch ist gescheitert. Der Vollbestand fuehrt nicht_mehr_da
    // dauerhaft, deshalb holt jeder Lauf Versaeumtes nach.
    // Ein Fehler wird geloggt und haelt den Lauf nicht auf; der naechste Lauf versucht es erneut.
    private async deleteChunksOfDeletedDocuments(index: string, spiderUpdate: SpiderUpdate): Promise<void> {
        if (this.chunkProcessor === undefined || this.elasticUtil === undefined) {
            return;
        }
        const deletedIds: Array<string> = [];
        for (const fileName in spiderUpdate.dateien) {
            if (spiderUpdate.dateien.hasOwnProperty(fileName) && fileName.endsWith('.json')
                && spiderUpdate.dateien[fileName].status === SpiderFileStatus.DELETED) {
                deletedIds.push(fileName.substring(fileName.lastIndexOf('/') + 1, fileName.lastIndexOf('.')));
            }
        }
        if (deletedIds.length === 0) {
            return;
        }
        try {
            await this.removeChunks(index, spiderUpdate, deletedIds, 'deleted documents');
        } catch (err) {
            console.error(`spider ${spiderUpdate.spider}: failed to remove the chunks of deleted documents: ${JSON.stringify(errorInfo(err))}`);
        }
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Neuaufbau (jobtyp 'neu'): der Hauptindex des Spiders wird geloescht und aus dem Vollbestand neu
    // gefuellt. Die Chunks liegen nicht in diesem Index, sondern in den beiden Chunk-Indizes, die sich alle
    // Spider teilen - das Loeschen des Hauptindex entfernt sie nicht. Ein Dokument, das im Index stand und im
    // Neuaufbau nicht mehr vorkommt, bekommt auch keinen nicht_mehr_da-Eintrag (der Vollbestand enthaelt nur,
    // was der Neuaufbau liefert). Seine Chunks werden deshalb hier entfernt, BEVOR der Index geloescht wird,
    // solange seine ID noch auslesbar ist. Dokumente, die der Neuaufbau wieder mitbringt, behalten ihre Chunks.
    // Anders als oben bricht ein Fehler den Lauf ab, bevor der Index geloescht wird: danach waeren die IDs
    // verloren, und kein spaeterer Lauf wuerde diese Chunks noch entfernen.
    private async deleteChunksOfDroppedDocuments(index: string, spiderUpdate: SpiderUpdate): Promise<void> {
        if (this.chunkProcessor === undefined || this.elasticUtil === undefined) {
            return;
        }
        if (!await this.existsIndex(index)) {
            return;
        }
        // Wieder indexiert wird, was im Vollbestand steht, nicht nicht_mehr_da ist und keine kaputt-Datei hat
        // (Dokumente mit einer kaputt-Datei laesst filterSpiderFiles aus).
        const broken: {[key: string]: boolean} = {};
        const kept: {[key: string]: boolean} = {};
        for (const fileName in spiderUpdate.dateien) {
            if (!spiderUpdate.dateien.hasOwnProperty(fileName)) {
                continue;
            }
            const id = fileName.substring(fileName.lastIndexOf('/') + 1, fileName.lastIndexOf('.'));
            const status = spiderUpdate.dateien[fileName].status;
            if (status === SpiderFileStatus.BROKEN) {
                broken[id] = true;
            } else if (fileName.endsWith('.json') && status !== SpiderFileStatus.DELETED) {
                kept[id] = true;
            }
        }
        const indexed = await this.fetchAllIds(index);
        const dropped = indexed.filter(id => !kept[id] || broken[id]);
        if (dropped.length === 0) {
            return;
        }
        try {
            await this.removeChunks(index, spiderUpdate, dropped, `documents that are not part of the rebuild (of ${indexed.length} indexed)`);
        } catch (err) {
            throw { index: index, message: 'failed to remove the chunks of documents that are not part of the rebuild; index not dropped', response: errorInfo(err) };
        }
    }

    // AENDERUNG: neue Funktion (gemeinsamer Teil der beiden Funktionen oben).
    // WARUM: Entfernt Chunks und Chunk-Jobs der angegebenen Dokumente. Vorher werden Dokumente ausgenommen,
    // die im Hauptindex eines ANDEREN Spiders stehen: wandert eine Kammer von einem Spider zu einem anderen,
    // steht dasselbe Dokument beim alten Spider dauerhaft auf nicht_mehr_da und ist beim neuen aktiv. Ohne
    // diese Ausnahme wuerde jeder Lauf des alten Spiders die Chunks des aktiven Dokuments loeschen, und
    // niemand legte sie wieder an (beim neuen Spider gilt das Dokument als unveraendert).
    private async removeChunks(index: string, spiderUpdate: SpiderUpdate, documentIds: Array<string>, what: string): Promise<void> {
        const elsewhere = await this.elasticUtil!.idsInIndices(`${this.elasticsearchIndex}-*,-${index}`, documentIds);
        const ids = documentIds.filter(id => !elsewhere.has(id));
        const cancelled = await this.chunkQueue.cancel(ids);
        const deleted = await this.chunkProcessor!.deleteChunksOfDocuments(ids);
        console.log(`spider ${spiderUpdate.spider}: ${ids.length} ${what}, ` +
            `${deleted} chunks removed, ${cancelled} chunk jobs cancelled` +
            (elsewhere.size > 0 ? `, ${elsewhere.size} documents skipped (indexed under another spider)` : ''));
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Liefert die IDs aller Dokumente eines Index, fuer den Neuaufbau (oben). fetchExistingSpiderFrame
    // eignet sich dafuer nicht: es liefert nur Dokumente mit Anhang (Filter auf attachment.content).
    // Seitenweise mit search_after und Sortierung nach id, wie dort.
    private async fetchAllIds(index: string, from?: Array<string>, ids: Array<string> = []): Promise<Array<string>> {
        const query: any = {
            size: 1000,
            query: { match_all: {} },
            _source: false,
            sort: [ { id: "desc"} ],
        };
        if (from !== undefined) {
            query.search_after = from;
        }
        const resp = await Axios.post(`${this.elasticsearchHost}/${index}/_search`, query, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).catch(err => {
            throw { index: index, response: err.response?.data?.error ?? err };
        });
        const hits: Array<any> = resp.data?.hits?.hits ?? [];
        let lastSort: Array<string> | undefined;
        for (const hit of hits) {
            ids.push(hit._id);
            lastSort = hit.sort;
        }
        if (lastSort !== undefined) {
            return this.fetchAllIds(index, lastSort, ids);
        }
        return ids;
    }

    async fetchExistingSpider(spider: string, index: string, dropIndex: boolean): Promise<SpiderDictionary> {
        const spiderDictionary: SpiderDictionary = {};
        return this.existsIndex(index).then(exists => {
            if (exists) {
                if (dropIndex) {
                    return this.deleteIndex(index).then(_ => spiderDictionary);
                }
                return this.fetchExistingSpiderFrame(spider, index, spiderDictionary).then(_ => spiderDictionary);
            } else {
                return spiderDictionary;
            }
        });
    }

    async existsIndex(index: string): Promise<boolean> {
        return Axios.head(`${this.elasticsearchHost}/${index}`, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(resp => {
            const exists = resp.status === 200;
            console.log(`index ${index}${exists ? '' : ' does not'} exist`);
            return exists;
        }).catch(err => {
            if (err.response && err.response.status) {
                const exists = err.response.status === 200;
                console.log(`index ${index}${exists ? '' : ' does not'} exist`);
                return exists;
            } else if (err.response && err.response.data && err.response.data.error) {
                throw { index: index, response: err.response.data.error }
            } else {
                throw { index: index, response: err };
            }
        });

    }

    async deleteIndex(index: string): Promise<void> {
        return Axios.delete(`${this.elasticsearchHost}/${index}`, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(resp => {
            console.log(`deleting index ${index}`)
        }).catch(err => {
            if (err.response && err.response.data && err.response.data.error) {
                throw { index: index, response: err.response.data.error }
            } else {
                throw { index: index, response: err };
            }
        });
    }

    async fetchExistingSpiderFrame(spider: string, index: string, spiderDictionary: SpiderDictionary, from?: Array<string>): Promise<void> {
        const query: any = {
            size: 1000,
            query: {
                bool: {
                    must: {
                        match_all: {}
                    },
                    filter: {
                        exists: {
                            field: "attachment.content"
                        }
                    }
                }
            },
            fields: ["source", "attachment.source", "attachment.content_type"],
            _source: false,
            sort: [ { id: "desc"} ],
        };
        if (from !== undefined) {
            query.search_after = from;
        }
        // WICHTIG: auch dieser Lesezugriff braucht die Zugangsdaten. Ohne auth lief er
        // nur auf Clustern mit anonymem Lesezugriff (alte Prod-Instanz); auf dem
        // KI-Cluster kam ein 401, das spiderDictionary blieb leer -> alles wurde bei
        // jedem Lauf neu indexiert und nicht_mehr_da-Loeschungen wurden still verworfen.
        return Axios.post(`${this.elasticsearchHost}/${index}/_search`, query, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        })
            .then(resp => {
                if (resp.data.hits !== undefined && resp.data.hits.hits !== undefined) {
                    let lastSort: Array<string> | undefined;
                    const hits: Array<any> = resp.data.hits.hits;
                    for (let hit of hits) {
                        const id: string = hit._id;
                        if (hit.fields !== undefined) {
                            const fields = hit.fields;
                            if (fields.hasOwnProperty("source") && fields["source"].length > 0) {
                                spiderDictionary[`${spider}/${id}.json`] = SpiderProcessor.getSequence(fields["source"][0]);
                            }
                            if (fields.hasOwnProperty("attachment.source") && fields["attachment.source"].length > 0) {
                                const extension = fields.hasOwnProperty("attachment.content_type")
                                        && fields["attachment.content_type"].length > 0
                                        && fields["attachment.content_type"][0] === "application/pdf" ? "pdf" : "html";
                                spiderDictionary[`${spider}/${id}.${extension}`] = SpiderProcessor.getSequence(fields["attachment.source"][0]);
                            }
                        }
                        lastSort = hit.sort;
                    }
                    if (lastSort !== undefined) {
                        return this.fetchExistingSpiderFrame(spider, index, spiderDictionary, lastSort);
                    }
                }
            })
            // Fehler NICHT verschlucken: ein gescheiterter Bestandsscan wuerde sonst wie
            // ein leerer Index wirken (Voll-Reindex statt Skip, keine Loeschungen).
            // Stattdessen wie bei den uebrigen ES-Aufrufen scheitern -> der Request
            // liefert einen Fehler und der Konsolidierer behandelt ihn als kritisch.
            .catch(err => {
                if (err.response && err.response.data && err.response.data.error) {
                    throw { index: index, response: err.response.data.error }
                } else {
                    throw { index: index, response: err };
                }
            });

    }

    private getIndex(spiderUpdate: SpiderUpdate) {
        return `${this.elasticsearchIndex}-${spiderUpdate.spider.toLowerCase()}`;
    }

    async processFiles(index: string, spiderUpdate: SpiderUpdate, spiderFilesList: Array<SpiderFiles>): Promise<void> {
        if (spiderFilesList.length === 0) {
            return; // Promise.resolve();
        }
        console.log(spiderFilesList[spiderFilesList.length - 1]);
        const processingSpiderFiles: Array<Promise<void>> = [];
        for (let idx = 0; idx < this.parallel; idx++) {
            let spiderFiles = spiderFilesList.pop();
            if (spiderFiles === undefined) {
                break;
            }
            processingSpiderFiles.push(
                this.documentBuilder.build(spiderUpdate, spiderFiles)
                    .then(doc =>
                        this.upsert(index, spiderUpdate, doc)
                            // AENDERUNG: Ein geloeschtes Dokument wird nicht mehr in die Chunk-Queue gestellt.
                            // WARUM: Bisher wurde es eingereiht; der Job scheiterte dann am Chunker (404) oder
                            // legte, wenn die Quelldateien noch da waren, die Chunks des geloeschten Dokuments
                            // neu an. Seine Chunks sind oben schon entfernt worden.
                            .then(() => doc.deleted ? undefined : this.chunkQueue.enqueue(doc.id, spiderUpdate)))
                    .catch(err => console.warn(`Failed to process file:`, err)));
        }
        console.log(spiderFilesList.length);
        await Promise.all(processingSpiderFiles);
        return this.processFiles(index, spiderUpdate, spiderFilesList);
    }

    async upsert(index: string, spiderUpdate: SpiderUpdate, document: ELDocument): Promise<void> {
        const {deleted, ...data} = document;
        const id = document.id;
        if (deleted) {
            return Axios.delete(`${this.elasticsearchHost}/${index}/_doc/${id}`, {
                maxContentLength: Infinity,
                maxBodyLength: Infinity,
                auth: {
                    username: this.elasticsearchUser,
                    password: this.elasticsearchPassword
                },
                httpsAgent: this.agent
            }).then(resp => {
                console.log(`deleting document ${id}`)
            }).catch(err => {
                if (err.response && err.response.data && err.response.data.error) {
                    throw { document: id, response: err.response.data.error }
                } else {
                    throw { document: id, response: err };
                }
            });
        } else {
            data.source = spiderUpdate.job;
            if (!data.hasOwnProperty('data') || data.data === undefined) {
                return Axios.post(`${this.elasticsearchHost}/${index}/_update/${id}`, {doc: data}, {
                    maxContentLength: Infinity,
                    maxBodyLength: Infinity,
                    auth: {
                        username: this.elasticsearchUser,
                        password: this.elasticsearchPassword
                    },
                    httpsAgent: this.agent
                }).then(resp => {
                    console.log(`updating document ${id}`)
                }).catch(err => {
                    if (err.response && err.response.data && err.response.data.error) {
                        throw { document: id, response: err.response.data.error }
                    } else {
                        throw { document: id, response: err };
                    }
                });
            } else {
                return Axios.put(`${this.elasticsearchHost}/${index}/_doc/${id}/?pipeline=attachment`, data, {
                    maxContentLength: Infinity,
                    maxBodyLength: Infinity,
                    auth: {
                        username: this.elasticsearchUser,
                        password: this.elasticsearchPassword
                    },
                    httpsAgent: this.agent
                }).then(resp => {
                    console.log(`inserting document ${id}, attachment length ${data.data!.length}`)
                }).catch(err => {
                    if (err.response && err.response.data && err.response.data.error) {
                        throw { document: id, response: err.response.data.error }
                    } else {
                        throw { document: id, response: err };
                    }
                });
            }
        }
    }

    private static filterSpiderFiles(spiderDictionary: SpiderDictionary, spiderUpdate: SpiderUpdate): Array<SpiderFiles> {
        const spiderFilesList: Array<SpiderFiles> = [];

        let filePath: string = '';
        let spiderFiles: SpiderFiles = {};

        //sort fileNames
        const files: Array<string> = []
        for (let fileName in spiderUpdate.dateien) {
            if (spiderUpdate.dateien.hasOwnProperty(fileName)) {
                files.push(fileName)
            }
        }
        files.sort()

        // Dokumente mit einer 'kaputt'-Datei (Inhaltsdatei fehlt auf dem Server -> Bauen
        // wuerde 404) KOMPLETT auslassen, nicht nur die eine Datei. Sonst wuerde z.B. bei
        // .html=kaputt / .json=identisch nur die .json indexiert (Teil-/kaputtes Dokument).
        const kaputteBasen = new Set<string>();
        for (let fileName of files) {
            if (spiderUpdate.dateien[fileName].status === SpiderFileStatus.BROKEN) {
                kaputteBasen.add(fileName.substring(0, fileName.lastIndexOf('.')));
            }
        }

        for (let fileName of files) {
            const spiderFile = spiderUpdate.dateien[fileName];
            const fileBase = fileName.substring(0, fileName.lastIndexOf('.'));
            if (kaputteBasen.has(fileBase)) { continue; }   // ganzes Dokument auslassen
            const fileType = fileName.substring(fileName.lastIndexOf('.') + 1);
            const alternativeType = fileType === 'html' ? 'pdf' : (fileType === 'pdf') ? 'html' : 'json';
            const existingSequence: number =
                spiderDictionary.hasOwnProperty(fileName) ? spiderDictionary[fileName] : -1;
            const alternativeSequence: number =
                spiderDictionary.hasOwnProperty(`${fileBase}.${alternativeType}`) ? spiderDictionary[`${fileBase}.${alternativeType}`] : -1;
            const skip = (fileType !== 'json' && existingSequence === -1) ? (alternativeSequence !== -1) : false;
            // AENDERUNG: Der Vergleich von last_change mit dem Stand im Index gilt jetzt fuer ALLE Status
            // (bisher nur fuer identisch/identisch_wieder_da; neu, update und anders_wieder_da wurden immer
            // indexiert).
            // WARUM: Der Status einer Datei bleibt im Vollbestand stehen, bis der Scraper sie wieder vom gescrapten Server liest.
            // 'neu', 'update' und 'anders_wieder_da' heissen also "war in Job last_change neu/geaendert",
            // nicht "ist jetzt zu indexieren". Ohne den Vergleich lief der ganze so markierte Altbestand bei
            // jedem Lauf erneut durch (CH_BGer: rund 173'000 Dokumente). Fehlt die Datei im Index
            // (existingSequence -1), ist die Bedingung immer erfuellt - fehlende Dokumente werden also
            // weiterhin nachgezogen.
            if (!skip && (((spiderFile.status === SpiderFileStatus.UPDATE || spiderFile.status === SpiderFileStatus.NEW ||
                spiderFile.status === SpiderFileStatus.CHANGED_AGAIN ||
                spiderFile.status === SpiderFileStatus.EQUAL || spiderFile.status === SpiderFileStatus.EQUAL_AGAIN) &&
                    SpiderProcessor.getSequence(spiderFile.last_change) > existingSequence) ||
                (spiderFile.status === SpiderFileStatus.DELETED && existingSequence !== -1))) {
                if (Object.keys(spiderFiles).length == 0) {
                    spiderFiles[fileName] = spiderFile;
                    filePath = fileBase;
                } else {
                    if (filePath === fileBase) {
                        spiderFiles[fileName] = spiderFile;
                    } else {
                        spiderFilesList.push(spiderFiles);
                        spiderFiles = {[fileName]: spiderFile};
                        filePath = fileBase;
                    }
                }
            }
        }
        if (Object.keys(spiderFiles).length > 0) {
            spiderFilesList.push(spiderFiles);
        }

        // Zu jeder (re)indexierten Gruppe die .json sicherstellen: DocumentBuilder braucht die
        // Meta. War die .json im Index aktuell und wurde weggefiltert, hier aus dem Vollbestand
        // nachziehen. Bleibt eine Gruppe ohne .json (keine Meta im Bestand), wird sie
        // uebersprungen, statt den ganzen Request mit "missing json" abzubrechen.
        const withMeta: Array<SpiderFiles> = [];
        for (const grp of spiderFilesList) {
            const someName = Object.keys(grp)[0];
            const base = someName.substring(0, someName.lastIndexOf('.'));
            const jsonName = `${base}.json`;
            if (!grp.hasOwnProperty(jsonName)) {
                if (spiderUpdate.dateien.hasOwnProperty(jsonName)) {
                    grp[jsonName] = spiderUpdate.dateien[jsonName];
                } else {
                    continue;
                }
            }
            withMeta.push(grp);
        }
        return withMeta;
    }

    private static getSequence(job?: string): number {
        if (job === undefined || job === null) {
            return 0;
        }
        return parseInt(job.substring(job.lastIndexOf('/') + 1))
    }
}
