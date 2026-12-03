import Axios from "axios";
import https from "https";
import fs from "fs";

export class ElasticUtil {

    private elasticsearchHost: string;
    private elasticsearchUser: string;
    private elasticsearchPassword: string;

    private agent = new https.Agent({
        ca: fs.readFileSync(`${process.env.ELASTICSEARCH_CERT_PATH}`),
        rejectUnauthorized: true
    });

    constructor() {
        this.elasticsearchHost = `${process.env.ELASTICSEARCH_HOST}`;
        this.elasticsearchUser = `${process.env.ELASTICSEARCH_USER}`;
        this.elasticsearchPassword = `${process.env.ELASTICSEARCH_PASSWORD}`;
    }

    async existsDocument(id: string, index: string): Promise<boolean> {
        return Axios.head(`${this.elasticsearchHost}/${index}/_doc/${id}`, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(resp => {
            const exists = resp.status === 200;
            console.log(`document ${index}/${id}${exists ? '' : ' does not'} exist`);
            return exists;
        }).catch(err => {
            if (err.response && err.response.status) {
                const exists = err.response.status === 200;
                console.log(`document ${index}/${id}${exists ? '' : ' does not'} exist`);
                return exists;
            } else if (err.response && err.response.data && err.response.data.error) {
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            } else {
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            }
        });

    }

    // Returns the subset of ids that already exist in the index, with one _mget instead of one HEAD per id.
    async existingIds(index: string, ids: Array<string>): Promise<Set<string>> {
        if (ids.length === 0) {
            return new Set();
        }
        return Axios.post(`${this.elasticsearchHost}/${index}/_mget?_source=false`, {ids}, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(resp => {
            const docs: Array<any> = resp.data.docs ?? [];
            return new Set(docs.filter(doc => doc.found).map(doc => doc._id as string));
        }).catch(err => {
            throw {
                index,
                message: err.message,
                code: err.code,
                response: err.response?.data?.error
            };
        });
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Vor und nach dem Indexieren der Chunks muss geprueft werden, ob das Dokument noch im Hauptindex
    // steht (ein geloeschtes Dokument darf keine Chunks bekommen). Die vorhandene Funktion existsDocument
    // eignet sich dafuer nicht: sie wertet jede Antwort ausser 200 als "nicht vorhanden", also auch einen
    // Berechtigungs- oder Serverfehler. Hier gilt nur 404 als "nicht vorhanden", alles andere wird geworfen.
    // HEAD auf die Dokument-ID ist realtime: ein eben erst indexiertes Dokument wird gefunden.
    async documentExists(index: string, id: string): Promise<boolean> {
        return Axios.head(`${this.elasticsearchHost}/${index}/_doc/${encodeURIComponent(id)}`, {
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(() => true).catch(err => {
            if (err.response?.status === 404) {
                return false;
            }
            throw {index, id, message: err.message, code: err.code, status: err.response?.status};
        });
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Liefert, welche der IDs in den angegebenen Indizes stehen. Gebraucht wird das (a) fuer die
    // Existenzpruefung, wenn der Spider des Dokuments nicht bekannt ist (/indexMicroChunk), und (b) um vor dem
    // Loeschen von Chunks festzustellen, ob ein Dokument unter einem anderen Spider indexiert ist.
    // indexPattern ist ein Muster wie "praefix-*", optional mit Ausschluss: "praefix-*,-praefix-ch_bger".
    async idsInIndices(indexPattern: string, ids: Array<string>): Promise<Set<string>> {
        const found = new Set<string>();
        const batchSize = 1000;
        for (let start = 0; start < ids.length; start += batchSize) {
            const batch = ids.slice(start, start + batchSize);
            const resp = await Axios.post(
                `${this.elasticsearchHost}/${indexPattern}/_search?ignore_unavailable=true&allow_no_indices=true`, {
                    // Dieselbe ID kann in mehreren Indizes stehen.
                    size: Math.min(batch.length * 3, 10000),
                    _source: false,
                    query: {ids: {values: batch}}
                }, {
                    maxContentLength: Infinity,
                    maxBodyLength: Infinity,
                    auth: {
                        username: this.elasticsearchUser,
                        password: this.elasticsearchPassword
                    },
                    httpsAgent: this.agent
                }).catch(err => {
                    throw {index: indexPattern, message: err.message, code: err.code, status: err.response?.status,
                        response: err.response?.data?.error};
                });
            for (const hit of (resp.data?.hits?.hits ?? []) as Array<any>) {
                found.add(hit._id);
            }
        }
        return found;
    }

    // AENDERUNG: neue Funktion.
    // WARUM: _delete_by_query sieht nur den durchsuchbaren Stand. Eben per _bulk geschriebene Eintraege (ohne
    // refresh) sind bis zum naechsten Refresh (Standard 1 s) unsichtbar und wuerden nicht geloescht. Ein
    // expliziter Refresh vor dem Loeschen macht sie sichtbar. indices: ein oder mehrere Indizes, kommagetrennt.
    async refresh(indices: string): Promise<void> {
        await Axios.post(`${this.elasticsearchHost}/${indices}/_refresh`, undefined, {
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).catch(err => {
            throw {
                index: indices,
                message: err.message,
                code: err.code,
                status: err.response?.status,
                response: err.response?.data?.error
            };
        });
    }

    // AENDERUNG: neue Funktion.
    // WARUM: Chunks werden jetzt geloescht (geloeschte Dokumente, alte Versionen, ueberzaehlige Chunks). Die
    // Chunks eines Dokuments sind nur ueber das Feld documentId zu finden, deshalb _delete_by_query.
    // conflicts=proceed: ein Chunk, der sich waehrend der Abfrage aendert, wird uebersprungen statt den
    // ganzen Aufruf scheitern zu lassen. Rueckgabe: Zahl der geloeschten Eintraege.
    async deleteByQuery(index: string, query: any): Promise<number> {
        return Axios.post(`${this.elasticsearchHost}/${index}/_delete_by_query?conflicts=proceed`, {query}, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            httpsAgent: this.agent
        }).then(resp => (resp.data?.deleted ?? 0) as number).catch(err => {
            throw {
                index,
                message: err.message,
                code: err.code,
                status: err.response?.status,
                response: err.response?.data?.error
            };
        });
    }

    // Indexes the documents with _bulk, split into requests of at most BULK_MAX_BYTES (default 20 MB).
    // Elasticsearch rejects larger requests with 413 (http.max_content_length, 100 MB by default), which
    // documents with thousands of micro chunks would otherwise exceed.
    async bulkIndex(index: string, docs: Array<{id: string, body: any}>): Promise<void> {
        if (docs.length === 0) {
            return;
        }
        const maxBytes = parseInt(`${process.env.BULK_MAX_BYTES || 20 * 1024 * 1024}`);
        let lines: Array<string> = [];
        let bytes = 0;
        let count = 0;
        for (const doc of docs) {
            const line = JSON.stringify({index: {_index: index, _id: doc.id}}) + '\n' + JSON.stringify(doc.body) + '\n';
            const lineBytes = Buffer.byteLength(line);
            if (lines.length > 0 && bytes + lineBytes > maxBytes) {
                await this.sendBulk(index, lines, count);
                lines = [];
                bytes = 0;
                count = 0;
            }
            lines.push(line);
            bytes += lineBytes;
            count++;
        }
        await this.sendBulk(index, lines, count);
        console.log(`bulk indexed ${docs.length} documents into ${index}`);
    }

    private async sendBulk(index: string, lines: Array<string>, count: number): Promise<void> {
        const resp = await Axios.post(`${this.elasticsearchHost}/_bulk`, lines.join(''), {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            headers: {
                'Content-Type': 'application/x-ndjson'
            },
            httpsAgent: this.agent
        }).catch(err => {
            throw {
                index,
                message: err.message,
                code: err.code,
                status: err.response?.status,
                response: err.response?.data?.error
            };
        });
        if (resp.data.errors) {
            const failed = (resp.data.items as Array<any>)
                .map(item => item.index)
                .filter(result => result.error !== undefined)
                .map(result => ({id: result._id, error: result.error}));
            throw {index, message: `bulk indexing failed for ${failed.length} of ${count} documents`, failed};
        }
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
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            } else {
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            }
        });

    }

    async createIndex(index: string, mapping: Object): Promise<any> {
        return Axios.put(`${this.elasticsearchHost}/${index}`, mapping, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            headers: {
                'Content-Type': 'application/json'
            },
            httpsAgent: this.agent
        }).then(resp => {
            console.log(`index ${index} created successfully`);
            return resp.data;
        }).catch(err => {
            if (err.response && err.response.data && err.response.data.error) {
                console.error(`failed to create index ${index}:`, err.response.data.error);
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            } else {
                console.error(`failed to create index ${index}:`, err);
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            }
        });
    }

    async updateIndex(index: string, mapping: Object): Promise<any> {
        return Axios.post(`${this.elasticsearchHost}/${index}/_mapping`, mapping, {
            maxContentLength: Infinity,
            maxBodyLength: Infinity,
            auth: {
                username: this.elasticsearchUser,
                password: this.elasticsearchPassword
            },
            headers: {
                'Content-Type': 'application/json'
            },
            httpsAgent: this.agent
        }).then(resp => {
            console.log(`index ${index} created successfully`);
            return resp.data;
        }).catch(err => {
            if (err.response && err.response.data && err.response.data.error) {
                console.error(`failed to create index ${index}:`, err.response.data.error);
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            } else {
                console.error(`failed to create index ${index}:`, err);
                throw {
                    index,
                    message: err.message,
                    code: err.code
                };
            }
        });
    }
}