'use strict';

// Usa o módulo SQLite nativo do Node.js (disponível desde v22.5, estável no v24)
// Não precisa instalar nenhuma dependência extra
const { DatabaseSync } = require('node:sqlite');
const path = require('path');
const fs = require('fs');

const dbDir = path.join(__dirname);
if (!fs.existsSync(dbDir)) {
  fs.mkdirSync(dbDir, { recursive: true });
}

const db = new DatabaseSync(path.join(dbDir, 'analyses.sqlite'));

// Inicializa schema
db.exec(`
  CREATE TABLE IF NOT EXISTS analyses (
    id            TEXT PRIMARY KEY,
    source_type   TEXT NOT NULL,
    source_url    TEXT,
    created_at    TEXT DEFAULT (datetime('now')),
    comment_count INTEGER NOT NULL DEFAULT 0,
    raw_result    TEXT NOT NULL
  );
`);

const saveAnalysis = (data) => {
  const stmt = db.prepare(`
    INSERT INTO analyses (id, source_type, source_url, comment_count, raw_result)
    VALUES (?, ?, ?, ?, ?)
  `);
  return stmt.run(data.id, data.source_type, data.source_url, data.comment_count, data.raw_result);
};

const getAnalysesList = () => {
  return db.prepare(`
    SELECT id, source_type, source_url, created_at, comment_count
    FROM analyses
    ORDER BY created_at DESC
  `).all();
};

const getAnalysis = (id) => {
  return db.prepare(`
    SELECT * FROM analyses WHERE id = ?
  `).get(id);
};

const deleteAnalysis = (id) => {
  return db.prepare(`DELETE FROM analyses WHERE id = ?`).run(id);
};

module.exports = { saveAnalysis, getAnalysesList, getAnalysis, deleteAnalysis };
