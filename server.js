'use strict';

require('dotenv').config();

const Fastify = require('fastify');
const path = require('path');
const { randomUUID } = require('crypto');
const db = require('./database/db');

const APIFY_TOKEN = process.env.APIFY_TOKEN;
const GEMINI_API_KEY = process.env.GEMINI_API_KEY;
const GEMINI_MODEL = process.env.GEMINI_MODEL || 'gemini-2.0-flash';
const PORT = parseInt(process.env.PORT || '3000', 10);

const fastify = Fastify({
  logger: { level: 'info' },
});

// Timeout estendido para chamadas longas (Apify pode levar até 5 min)
fastify.server.timeout = 360000;
fastify.server.keepAliveTimeout = 360000;

// Plugins
fastify.register(require('@fastify/cors'), { origin: true });
fastify.register(require('@fastify/static'), {
  root: path.join(__dirname, 'public'),
  prefix: '/',
});

// ──────────────────────────────────────────────────────────────────────
// POST /api/analyze
// ──────────────────────────────────────────────────────────────────────
fastify.post(
  '/api/analyze',
  {
    config: { rawBody: false },
    schema: {
      body: {
        type: 'object',
        required: ['type'],
        properties: {
          type: { type: 'string', enum: ['url', 'json'] },
          url: { type: 'string' },
          maxComments: { type: 'number', default: 50 },
          comments: { type: 'array' },
        },
      },
    },
  },
  async (request, reply) => {
    const { type, url, maxComments = 50, comments } = request.body;
    let commentsArray = [];

    // ── Etapa 1: Coletar comentários ──────────────────────────────────
    if (type === 'url') {
      if (!APIFY_TOKEN) {
        return reply.status(400).send({ step: 1, error: 'APIFY_TOKEN não configurado no servidor. Verifique o arquivo .env.' });
      }
      if (!url || !url.includes('instagram.com')) {
        return reply.status(400).send({ step: 1, error: 'URL do Instagram inválida.' });
      }

      fastify.log.info(`[Apify] Buscando comentários de: ${url}`);

      try {
        const requestBody = JSON.stringify({
          directUrls: [url],
          resultsLimit: maxComments,
          // Adiciona variações do parâmetro para garantir
          maxItems: maxComments,
          limit: maxComments,
        });

        const startRes = await fetch(
          `https://api.apify.com/v2/acts/apify~instagram-comment-scraper/runs?token=${APIFY_TOKEN}`,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              'Content-Length': Buffer.byteLength(requestBody).toString(),
            },
            body: requestBody,
            signal: AbortSignal.timeout(10000),
          }
        );

        const startData = await startRes.json();
        const runId = startData?.data?.id;
        const datasetId = startData?.data?.defaultDatasetId;

        // Polling
        let runStatus = 'RUNNING';
        let finalRunData = null;
        let attempts = 0;
        while (runStatus === 'RUNNING' || runStatus === 'READY') {
          await new Promise(r => setTimeout(r, 5000));
          const statusRes = await fetch(
            `https://api.apify.com/v2/acts/apify~instagram-comment-scraper/runs/${runId}?token=${APIFY_TOKEN}`
          );
          const statusData = await statusRes.json();
          runStatus = statusData?.data?.status;
          finalRunData = statusData?.data;
          fastify.log.info(`[Apify] Status: ${runStatus} (tentativa ${attempts + 1})`);
          if (++attempts > 60) break;
        }

        const finalDatasetId = finalRunData?.defaultDatasetId || datasetId;
        fastify.log.info(`[Apify] datasetId inicial: ${datasetId} | finalDatasetId: ${finalDatasetId}`);

        // Busca SEM limit para pegar tudo que o actor coletou
        const itemsRes = await fetch(
          `https://api.apify.com/v2/datasets/${finalDatasetId}/items?token=${APIFY_TOKEN}&clean=true`
        );
        const apifyData = await itemsRes.json();
        fastify.log.info(`[Apify] Total bruto no dataset: ${apifyData.length}`);

        // Fatia até maxComments DEPOIS de buscar tudo
        const sliced = apifyData.slice(0, maxComments);

        // Logo após o polling, antes de buscar o dataset:
        const runDetailsRes = await fetch(
          `https://api.apify.com/v2/acts/apify~instagram-scraper/runs/${runId}?token=${APIFY_TOKEN}`
        );
        const runDetails = await runDetailsRes.json();
        fastify.log.info(`[Apify] Run finalizado: status=${runDetails?.data?.status} exitCode=${runDetails?.data?.exitCode} stats=${JSON.stringify(runDetails?.data?.stats)}`);

        // Também logue o key-value store para ver se tem log de erro
        const kvStoreId = runDetails?.data?.defaultKeyValueStoreId;
        const outputRes = await fetch(
          `https://api.apify.com/v2/key-value-stores/${kvStoreId}/records/OUTPUT?token=${APIFY_TOKEN}`
        );
        const outputText = await outputRes.text();
        fastify.log.info(`[Apify] OUTPUT do run: ${outputText.slice(0, 500)}`);

        // 3. Verificar contagem real
        const datasetInfoRes = await fetch(
          `https://api.apify.com/v2/datasets/${finalDatasetId}?token=${APIFY_TOKEN}`
        );
        const datasetInfo = await datasetInfoRes.json();
        fastify.log.info(`[Apify] Dataset ${finalDatasetId} tem ${datasetInfo?.data?.itemCount} itens`);


        commentsArray = apifyData
          .map((item, idx) => ({
            id: idx + 1,
            text: cleanCommentText(item.text || item.comment || ''),
            ownerUsername: item.ownerUsername || item.username || 'anônimo',
            timestamp: item.timestamp || '',
          }))
          .filter((c) => c.text.length > 0);

        fastify.log.info(`[Apify] ${commentsArray.length} comentários coletados.`);
      } catch (err) {
        fastify.log.error(`[Apify] Exceção: ${err.message}`);
        return reply.status(502).send({ step: 1, error: `Falha ao conectar ao Apify: ${err.message}` });
      }
    } else if (type === 'json') {
      if (!comments || !Array.isArray(comments) || comments.length === 0) {
        return reply.status(400).send({ step: 1, error: 'Array de comentários inválido ou vazio.' });
      }

      commentsArray = comments.map((c, idx) => ({
        id: idx + 1,
        text: cleanCommentText(
          typeof c === 'string'
            ? c
            : c.text || c.comment || c.texto || c.comentario || '' // ✅ adicionado c.comentario
        ),
        ownerUsername: c.ownerUsername || c.username || c.usuario || 'anônimo', // ✅ adicionado c.usuario
      })).filter((c) => c.text.length > 0);
    } else {
      return reply.status(400).send({ error: 'Tipo inválido. Use "url" ou "json".' });
    }

    if (commentsArray.length === 0) {
      return reply.status(400).send({ step: 2, error: 'Nenhum comentário com texto válido encontrado.' });
    }

    // ── Etapa 2: Montar prompt e chamar Gemini ────────────────────────
    if (!GEMINI_API_KEY) {
      return reply.status(400).send({ step: 2, error: 'GEMINI_API_KEY não configurada no servidor. Verifique o arquivo .env.' });
    }

    // Monta payload mínimo: apenas id + texto limpo (economiza tokens)
    const commentsForPrompt = commentsArray.map((c) => ({ id: c.id, t: c.text }));
    const commentsJson = JSON.stringify(commentsForPrompt); // sem indentação = menos tokens
    const prompt = buildGeminiPrompt(commentsJson);

    const estimatedTokens = Math.ceil(commentsJson.length / 4);
    fastify.log.info(`[Gemini] Payload: ${commentsJson.length} chars ≈ ${estimatedTokens} tokens estimados.`);

    fastify.log.info(`[Gemini] Enviando ${commentsArray.length} comentários para análise (modelo: ${GEMINI_MODEL})...`);

    let analysisResult;
    try {
      const geminiData = await callGeminiWithRetry(prompt, fastify.log);
      const rawText = geminiData?.candidates?.[0]?.content?.parts?.[0]?.text;

      if (!rawText) {
        return reply.status(502).send({ step: 3, error: 'Gemini não retornou conteúdo. Verifique a chave de API.' });
      }

      analysisResult = JSON.parse(rawText);

      // CORREÇÃO CRÍTICA: Injetar o texto original de volta no resultado
      if (analysisResult && analysisResult.analise_individual) {
        analysisResult.analise_individual.forEach(item => {
          const original = commentsArray.find(c => c.id === item.id_comentario);
          if (original) item.texto = original.text; // Salva para o painel ler!
        });
      }

      fastify.log.info(`[Gemini] Análise concluída.`);
    } catch (err) {
      fastify.log.error(`[Gemini] Exceção: ${err.message}`);
      // Repassa erro de rate limit com status 429 para o cliente
      const statusCode = err.statusCode === 429 ? 429 : 502;
      return reply.status(statusCode).send({ step: 3, error: err.message });
    }

    // ── Etapa 3: Salvar no SQLite e retornar ─────────────────────────
    const analysisId = randomUUID();

    db.saveAnalysis({
      id: analysisId,
      source_type: type === 'url' ? 'instagram_url' : 'json',
      source_url: url || null,
      comment_count: commentsArray.length,
      raw_result: JSON.stringify(analysisResult),
    });

    fastify.log.info(`[DB] Análise salva: ${analysisId}`);

    return reply.status(201).send({
      analysisId,
      count: commentsArray.length,
    });
  }
);

// ──────────────────────────────────────────────────────────────────────
// GET /api/analyses — lista de análises salvas
// ──────────────────────────────────────────────────────────────────────
fastify.get('/api/analyses', async (request, reply) => {
  const analyses = db.getAnalysesList();
  return reply.send(analyses);
});

// ──────────────────────────────────────────────────────────────────────
// GET /api/analyses/:id — detalhes de uma análise
// ──────────────────────────────────────────────────────────────────────
fastify.get('/api/analyses/:id', async (request, reply) => {
  const analysis = db.getAnalysis(request.params.id);
  if (!analysis) {
    return reply.status(404).send({ error: 'Análise não encontrada.' });
  }
  return reply.send({
    ...analysis,
    raw_result: JSON.parse(analysis.raw_result),
  });
});

// ──────────────────────────────────────────────────────────────────────
// DELETE /api/analyses/:id
// ──────────────────────────────────────────────────────────────────────
fastify.delete('/api/analyses/:id', async (request, reply) => {
  db.deleteAnalysis(request.params.id);
  return reply.send({ success: true });
});

// ──────────────────────────────────────────────────────────────────────
// Start
// ──────────────────────────────────────────────────────────────────────
const start = async () => {
  try {
    await fastify.listen({ port: PORT, host: '0.0.0.0' });
    console.log(`\n🚀 Servidor rodando em http://localhost:${PORT}\n`);
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();

// ──────────────────────────────────────────────────────────────────────
// Gemini: chamada com retry automático em caso de 429
// ──────────────────────────────────────────────────────────────────────
async function callGeminiWithRetry(prompt, log, maxRetries = 3) {
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${GEMINI_API_KEY}`;

  const body = JSON.stringify({
    contents: [{ parts: [{ text: prompt }] }],
    generationConfig: {
      responseMimeType: 'application/json',
      responseSchema: getGeminiResponseSchema(),
      temperature: 0.2,
    },
    // ADIÇÃO CRÍTICA: Desliga os filtros de segurança que bloqueiam comentários de internet
    safetySettings: [
      { category: "HARM_CATEGORY_HARASSMENT", threshold: "BLOCK_NONE" },
      { category: "HARM_CATEGORY_HATE_SPEECH", threshold: "BLOCK_NONE" },
      { category: "HARM_CATEGORY_SEXUALLY_EXPLICIT", threshold: "BLOCK_NONE" },
      { category: "HARM_CATEGORY_DANGEROUS_CONTENT", threshold: "BLOCK_NONE" }
    ]
  });

  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    log.info(`[Gemini] Tentativa ${attempt}/${maxRetries}...`);

    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body,
      signal: AbortSignal.timeout(180000),
    });

    if (res.ok) {
      return res.json();
    }

    const errBody = await res.json().catch(() => ({}));
    const status = res.status;

    if (status === 429 && attempt < maxRetries) {
      const retryDetails = errBody?.error?.details?.find(d => d['@type']?.includes('RetryInfo'));
      const retryDelaySec = parseInt(retryDetails?.retryDelay || '30') || 30;
      const waitMs = (retryDelaySec + 2) * 1000;

      log.warn(`[Gemini] Rate limit 429. Aguardando ${retryDelaySec}s...`);
      await new Promise(resolve => setTimeout(resolve, waitMs));
      continue;
    }

    // Deixa o erro muito mais claro no seu console
    const errMsg = errBody?.error?.message || res.statusText;
    log.error(`[Gemini Detalhes do Erro]: ${JSON.stringify(errBody)}`);

    const err = new Error(`Erro na API do Gemini (${status}): ${errMsg}`);
    err.statusCode = status;
    throw err;
  }
}

// ──────────────────────────────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────────────────────────────

function buildGeminiPrompt(commentsJson) {
  return `Você é um especialista em psicologia computacional utilizando a linguagem HUMAINE EARL.

Analise o conjunto de comentários abaixo:
${commentsJson}

Considere os 48 descritores de emoção da HUMAINE EARL agrupados em 10 clusters (Negativas intensas, Negativas sem controle, Pensamentos negativos, Negativas passivas, Agitação, Positivas animadas, Cuidado/Afeto, Pensamentos positivos, Positivas calmas e Reativas).

TAREFA:
1. Analise cada comentário brevemente (apenas os dados categóricos, dimensionais e appraisal).
2. Após analisar todos os comentários, gere UMA ÚNICA síntese geral e UM ÚNICO plano de insights estratégicos para o conjunto como um todo.

Retorne APENAS um JSON estritamente de acordo com o schema solicitado.`;
}

// ──────────────────────────────────────────────────────────────────────
// Limpeza de texto para economizar tokens no Gemini
// ──────────────────────────────────────────────────────────────────────
function cleanCommentText(text) {
  if (!text || typeof text !== 'string') return '';

  return text
    .replace(/https?:\/\/\S+/g, '')     // remove URLs
    .replace(/#\w+/g, '')               // remove hashtags
    .replace(/\s+/g, ' ')              // colapsa espaços/newlines múltiplos
    .trim()
    .slice(0, 600);                     // limita a 600 chars por comentário
}


function getGeminiResponseSchema() {
  const appraisalLevels = ['baixa', 'moderada baixa', 'moderada', 'moderada alta', 'alta'];

  return {
    type: 'object',
    properties: {
      analise_individual: {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            id_comentario: { type: 'integer' },
            categorical_emotions: {
              type: 'array',
              items: {
                type: 'object',
                properties: {
                  cluster: { type: 'string' },
                  emotions: { type: 'array', items: { type: 'string' } },
                  intensity_score_cluster: { type: 'number' }
                },
                required: ['cluster', 'emotions', 'intensity_score_cluster'],
              },
            },
            dimensional_emotions: {
              type: 'object',
              properties: {
                valence: { type: 'number' },
                arousal: { type: 'number' },
                dominance: { type: 'number' },
              },
              required: ['valence', 'arousal', 'dominance'],
            },
            appraisal_cognitive_evaluation: {
              type: 'object',
              properties: {
                novelty: { type: 'string', enum: appraisalLevels },
                intrinsic_pleasantness: { type: 'string', enum: appraisalLevels },
                goal_conduciveness: { type: 'string', enum: appraisalLevels },
                coping_potential: { type: 'string', enum: appraisalLevels },
              },
              required: ['novelty', 'intrinsic_pleasantness', 'goal_conduciveness', 'coping_potential'],
            },
          },
          required: ['id_comentario', 'categorical_emotions', 'dimensional_emotions', 'appraisal_cognitive_evaluation'],
        },
      },
      sintese_geral_do_publico: {
        type: 'object',
        properties: {
          interpretacao_dimensional: { type: 'string' },
          interpretacao_categorial: { type: 'string' },
          interpretacao_cognitiva: { type: 'string' },
        },
        required: ['interpretacao_dimensional', 'interpretacao_categorial', 'interpretacao_cognitiva'],
      },
      insights_estrategicos_comunicacao: {
        type: 'object',
        properties: {
          o_que_aproveitar: { type: 'string' },
          o_que_evitar: { type: 'string' },
          temas_novos_conteudos: { type: 'string' },
        },
        required: ['o_que_aproveitar', 'o_que_evitar', 'temas_novos_conteudos'],
      },
    },
    required: ['analise_individual', 'sintese_geral_do_publico', 'insights_estrategicos_comunicacao'],
  };
}