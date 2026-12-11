const fs = require('fs');
const path = require('path');

/**
 * SearchManager (BLUSUKAN)
 * Handles Full-Text Search (FTS) using a simple Inverted Index.
 * 
 * System Table: _fts_index
 * Structure: { term: { table: { rowId: [col1, col2] } } }
 * OR Simplified: { term: [ { t: table, id: rowId, c: col } ] }
 */
class SearchManager {
    constructor(engine) {
        this.engine = engine;
        this.indexPath = null;
        this.index = {}; // In-memory inverted index
        this.stopWords = new Set(['dan', 'atau', 'yang', 'di', 'ke', 'dari', 'ini', 'itu', 'the', 'and', 'or', 'of', 'to', 'in']);
        this.isDirty = false;
        this.saveTimer = null;
    }

    /**
     * Initialize FTS Index
     */
    async init() {
        this.indexPath = path.join(this.engine.dbPath, '_fts_index.json');

        if (fs.existsSync(this.indexPath)) {
            try {
                const data = fs.readFileSync(this.indexPath, 'utf8');
                this.index = JSON.parse(data);
            } catch (e) {
                console.error("Failed to load FTS index:", e);
                this.index = {};
            }
        }
    }

    /**
     * Save index to disk - Optimized with debounce
     */
    save(immediate = false) {
        if (!this.indexPath) return;

        if (immediate) {
            this._doSave();
            return;
        }

        this.isDirty = true;
        if (!this.saveTimer) {
            this.saveTimer = setTimeout(() => {
                this._doSave();
            }, 5000); // Save every 5 seconds if dirty
        }
    }

    _doSave() {
        if (!this.isDirty || !this.indexPath) return;
        try {
            fs.writeFileSync(this.indexPath, JSON.stringify(this.index));
            this.isDirty = false;
        } catch (e) {
            console.error("Failed to save FTS index:", e.message);
        }
        if (this.saveTimer) {
            clearTimeout(this.saveTimer);
            this.saveTimer = null;
        }
    }

    /**
     * Tokenize text into words
     */
    tokenize(text) {
        if (text === null || text === undefined) return [];
        const str = String(text).toLowerCase();
        return str
            .replace(/[^\w\s]/g, '') // Remove punctuation
            .split(/\s+/)
            .filter(w => w.length > 2 && !this.stopWords.has(w));
    }

    /**
     * Index a row's data
     * Called on INSERT/UPDATE
     */
    indexRow(table, id, data) {
        for (const [col, val] of Object.entries(data)) {
            const tokens = this.tokenize(val);
            for (const token of tokens) {
                if (!this.index[token]) this.index[token] = [];

                // Avoid duplicates
                const exists = this.index[token].find(entry => entry.t === table && entry.id === id);
                if (!exists) {
                    this.index[token].push({ t: table, id: id });
                }
            }
        }
        this.save(); // Debounced save
    }

    /**
     * Remove tokens for a row
     * Called on UPDATE (before re-index) / DELETE
     */
    deindexRow(table, id) {
        let changed = false;
        for (const token in this.index) {
            const initialLen = this.index[token].length;
            this.index[token] = this.index[token].filter(entry => !(entry.t === table && entry.id === id));
            if (this.index[token].length !== initialLen) {
                changed = true;
                if (this.index[token].length === 0) {
                    delete this.index[token];
                }
            }
        }
        if (changed) this.save();
    }

    /**
     * Perform Search
     * Query: BLUSUKAN KE [table] CARI "term"
     */
    search(table, term) {
        const tokens = this.tokenize(term);
        if (tokens.length === 0) return [];

        // Find matches for all tokens (AND logic)
        // We use Intersection of result sets across all search tokens.
        // "term1 term2" means rows that contain BOTH terms.
        let candidateIds = null;

        for (const token of tokens) {
            const entries = this.index[token] || [];
            const ids = entries.filter(e => e.t === table).map(e => e.id);

            if (candidateIds === null) {
                // First token: initialize the candidate set
                candidateIds = new Set(ids);
            } else {
                // Intersection (AND): keep only IDs present in both sets
                const currentSet = new Set(ids);
                candidateIds = new Set([...candidateIds].filter(x => currentSet.has(x)));
            }

            // Early exit: no candidates remain, stop processing
            if (candidateIds.size === 0) break;
        }

        if (!candidateIds || candidateIds.size === 0) return [];

        // Retrieve actual rows using engine's scan
        // NOTE: WowoEngine has no public random-access row getter, so we
        // perform a table scan and filter by the candidate ID set.
        // This is safe and consistent with the rest of the engine.
        const entry = this.engine.tableManager.findTableEntry(table);
        if (!entry) return [];

        // Scan the table and keep only rows whose _id or id matches a candidate
        const allRows = this.engine._scanTable(entry, null);
        return allRows.filter(r => candidateIds.has(r._id) || candidateIds.has(r.id));
    }
}

module.exports = SearchManager;
