require('dotenv').config();
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const xrpl = require('xrpl');
const fs = require('fs');
const path = require('path');
const config = require('./config');
const XRPLEngine = require('./engine');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });

const engine = new XRPLEngine();

const WINDOW_60S_MS = 60 * 1000;
const WINDOW_300S_MS = 5 * 60 * 1000;
const OBI_DECAY_LAMBDA = 0.25;

let cvdRLUSD = 0;
let totalVolumeRLUSDAcumulado = 0;
let totalVolumeXRPAcumulado = 0;
let vwapAtual = 0;
let tradeHistory = [];
let tradeEventsWindow = [];
let midPriceHistory = [];
let tickHistory = [];
const MAX_TICK_HISTORY = 12000;
const MAX_HISTORY_RETENTION_MS = 7 * 24 * 60 * 60 * 1000; // 7 dias (168h)
let ledgerFlowEvents = [];
let lastTelemetryRunMs = 0;
let replaySessionBuffer = [];
const MAX_REPLAY_FRAMES = 240;

let midShiftBuffer = [];

function calcularMidEstabilizado(rawMidPrice) {
    if (!Number.isFinite(rawMidPrice) || rawMidPrice <= 0) return rawMidPrice;
    const recentes = midPriceHistory.slice(-3).map(p => p.price).filter(p => Number.isFinite(p) && p > 0);
    if (recentes.length < 2) {
        midShiftBuffer = [];
        return rawMidPrice;
    }

    const ordenados = [...recentes].sort((a, b) => a - b);
    const mediana = ordenados[Math.floor(ordenados.length / 2)];
    const desvioPct = mediana > 0 ? (Math.abs(rawMidPrice - mediana) / mediana) * 100 : 0;

    // Filtra apenas spikes isolados acima de 5% em um único tick;
    // ao confirmar 2 leituras no novo patamar, limpa midPriceHistory para não reiniciar dente-de-serra.
    if (desvioPct > 5.0) {
        midShiftBuffer.push(rawMidPrice);
        if (midShiftBuffer.length > 2) midShiftBuffer.shift();
        if (midShiftBuffer.length === 2) {
            const refNovo = midShiftBuffer[0];
            const consistente = Math.abs((rawMidPrice - refNovo) / refNovo) * 100 <= 1.5;
            if (consistente) {
                midShiftBuffer = [];
                midPriceHistory = [];
                return rawMidPrice;
            }
        }
        return mediana;
    }
    midShiftBuffer = [];
    return rawMidPrice;
}

let runtimeConfig = {
    minSwingLegPct: 1.20,
    reversalConfirmPct: 0.25,
    minCandles5mBetweenPivots: 3,
    ofiThreshold: parseFloat(process.env.OFI_THRESHOLD || "0.55"),
    slippageAmountRlusd: 1000,
    whaleThresholdRlusd: Math.max(parseFloat(process.env.WHALE_THRESHOLD_RLUSD || "5000"), 50),
    whaleThresholdXrp: Math.max(parseFloat(process.env.WHALE_THRESHOLD_XRP || "25000"), 100),
    pollingIntervalMs: Math.max(parseInt(process.env.POLLING_INTERVAL_MS || "5000", 10), 2500),
    emaTrendFilter: process.env.EMA_TREND_FILTER === "true",
    enableTelegramAlerts: process.env.ENABLE_TELEGRAM_ALERTS === "true"
};

const WINDOW_1H_MS = 60 * 60 * 1000;
const WINDOW_24H_MS = 24 * 60 * 60 * 1000;
let macroWhaleEvents = [];

const SWINGS_PERSIST_DIR = process.env.TELEMETRY_DATA_DIR
    ? path.resolve(process.env.TELEMETRY_DATA_DIR)
    : path.join(__dirname, 'data');
const SWINGS_PERSIST_FILE = path.join(SWINGS_PERSIST_DIR, 'daily_swings_24h.json');
const RUNTIME_CONFIG_FILE = path.join(SWINGS_PERSIST_DIR, 'runtime_config.json');

function salvarRuntimeConfigJSON() {
    try {
        if (!fs.existsSync(SWINGS_PERSIST_DIR)) {
            fs.mkdirSync(SWINGS_PERSIST_DIR, { recursive: true });
        }
        const tmpFile = `${RUNTIME_CONFIG_FILE}.tmp`;
        fs.writeFileSync(tmpFile, JSON.stringify(runtimeConfig, null, 2), 'utf8');
        fs.renameSync(tmpFile, RUNTIME_CONFIG_FILE);
    } catch (err) {
        console.error("[ERRO PERSISTENCIA RUNTIME_CONFIG]", err.message);
    }
}

function carregarRuntimeConfigJSON() {
    try {
        if (!fs.existsSync(RUNTIME_CONFIG_FILE)) {
            salvarRuntimeConfigJSON();
            return;
        }
        const raw = fs.readFileSync(RUNTIME_CONFIG_FILE, 'utf8');
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== 'object') return;

        if (Number.isFinite(Number(parsed.minSwingLegPct))) {
            runtimeConfig.minSwingLegPct = Math.max(0.10, Math.min(20.0, Number(parsed.minSwingLegPct)));
        }
        if (Number.isFinite(Number(parsed.reversalConfirmPct))) {
            runtimeConfig.reversalConfirmPct = Math.max(0.05, Math.min(10.0, Number(parsed.reversalConfirmPct)));
        }
        if (Number.isFinite(Number(parsed.minCandles5mBetweenPivots))) {
            runtimeConfig.minCandles5mBetweenPivots = Math.max(1, Math.min(30, Math.round(Number(parsed.minCandles5mBetweenPivots))));
        }
        if (Number.isFinite(Number(parsed.ofiThreshold))) {
            runtimeConfig.ofiThreshold = Math.max(0.1, Math.min(0.99, Number(parsed.ofiThreshold)));
        }
        if (Number.isFinite(Number(parsed.slippageAmountRlusd))) {
            runtimeConfig.slippageAmountRlusd = Math.max(10, Math.min(1000000, Number(parsed.slippageAmountRlusd)));
        }
        if (Number.isFinite(Number(parsed.whaleThresholdRlusd))) {
            runtimeConfig.whaleThresholdRlusd = Math.max(50, Math.min(10000000, Number(parsed.whaleThresholdRlusd)));
        }
        if (Number.isFinite(Number(parsed.whaleThresholdXrp))) {
            runtimeConfig.whaleThresholdXrp = Math.max(100, Math.min(100000000, Number(parsed.whaleThresholdXrp)));
        }
        if (Number.isFinite(Number(parsed.pollingIntervalMs))) {
            runtimeConfig.pollingIntervalMs = Math.max(1500, Math.min(30000, Math.round(Number(parsed.pollingIntervalMs))));
        }
        if (typeof parsed.emaTrendFilter === 'boolean') {
            runtimeConfig.emaTrendFilter = parsed.emaTrendFilter;
        }
        if (typeof parsed.enableTelegramAlerts === 'boolean') {
            runtimeConfig.enableTelegramAlerts = parsed.enableTelegramAlerts;
        }
        console.log(`[PERSISTENCIA CONFIG] Parâmetros restaurados (EMA=${runtimeConfig.emaTrendFilter}, OFI=${runtimeConfig.ofiThreshold}).`);
    } catch (err) {
        console.error("[ERRO LEITURA RUNTIME_CONFIG]", err.message);
    }
}

let currentUtcDayKey = null;
let dailySwings = [];
let pivotState = {
    seeking: "ANY", // "ANY" | "TOP" | "BOTTOM"
    lastPivotKind: null,
    lastPivotPrice: null,
    lastPivotCandle5mStartMs: null,
    candidateHigh: null,
    candidateLow: null,
    legMovePct: 0,
    phaseLabel: "AGUARDANDO_DADOS"
};

function getUtcDayKey(dateObj = new Date()) {
    return dateObj.toISOString().slice(0, 10);
}

function formatUtcAndBrtTime(dateObj = new Date()) {
    const utcTime = dateObj.toISOString().slice(11, 19);
    const brtTime = dateObj.toLocaleTimeString('pt-BR', {
        timeZone: 'America/Sao_Paulo',
        hour12: false
    });
    return `${utcTime} UTC / ${brtTime} BRT`;
}

function salvarEstadoSwingsJSON() {
    try {
        if (!fs.existsSync(SWINGS_PERSIST_DIR)) {
            fs.mkdirSync(SWINGS_PERSIST_DIR, { recursive: true });
        }
        const payload = {
            utcDayKey: currentUtcDayKey || getUtcDayKey(new Date()),
            updatedAtIso: new Date().toISOString(),
            dailySwings: Array.isArray(dailySwings) ? dailySwings.slice(0, 50) : [],
            pivotState
        };
        const tmpFile = `${SWINGS_PERSIST_FILE}.tmp`;
        fs.writeFileSync(tmpFile, JSON.stringify(payload, null, 2), 'utf8');
        fs.renameSync(tmpFile, SWINGS_PERSIST_FILE);
    } catch (err) {
        console.error("[ERRO PERSISTENCIA JSON]", err.message);
    }
}

function carregarEstadoSwingsJSON() {
    const todayKey = getUtcDayKey(new Date());
    currentUtcDayKey = todayKey;

    try {
        if (!fs.existsSync(SWINGS_PERSIST_FILE)) {
            salvarEstadoSwingsJSON();
            return;
        }
        const raw = fs.readFileSync(SWINGS_PERSIST_FILE, 'utf8');
        const parsed = JSON.parse(raw);

        if (parsed && Array.isArray(parsed.dailySwings)) {
            const fileDayKey = typeof parsed.utcDayKey === 'string' ? parsed.utcDayKey : null;
            dailySwings = parsed.dailySwings
                .filter(item => {
                    if (!item || typeof item !== 'object') return false;
                    if (typeof item.utcDayKey === 'string') return item.utcDayKey === todayKey;
                    return fileDayKey === todayKey;
                })
                .slice(0, 50);

            if (parsed.pivotState && typeof parsed.pivotState === 'object') {
                pivotState = {
                    ...pivotState,
                    ...parsed.pivotState
                };
            } else if (dailySwings.length > 0) {
                const ultimo = dailySwings[0];
                pivotState.lastPivotKind = ultimo.kind;
                pivotState.lastPivotPrice = Number(ultimo.price);
                pivotState.seeking = ultimo.kind === "TOPO" ? "BOTTOM" : "TOP";
            }
            salvarEstadoSwingsJSON();
            console.log(`[PERSISTENCIA JSON] Carregados ${dailySwings.length} swings do ciclo UTC ${todayKey}.`);
        } else {
            dailySwings = [];
            salvarEstadoSwingsJSON();
            console.log(`[PERSISTENCIA JSON] Estado iniciado (${todayKey}).`);
        }
    } catch (err) {
        console.error("[ERRO LEITURA JSON]", err.message);
        dailySwings = [];
    }
}

const TELEMETRY_STATE_FILE = path.join(SWINGS_PERSIST_DIR, 'telemetry_history_state.json');
const MAX_CANDLES_1M_STORED = 10080; // 7 dias
const MAX_CANDLES_5M_STORED = 2016;  // 7 dias
const MAX_CANDLES_15M_STORED = 672;  // 7 dias
const MAX_CANDLES_1H_STORED = 168;   // 7 dias
const CANDLE_1M_MS = 60 * 1000;
const CANDLE_5M_MS = 5 * 60 * 1000;
const CANDLE_15M_MS = 15 * 60 * 1000;
const CANDLE_1H_MS = 60 * 60 * 1000;

let candles1m = [];
let candles5m = [];
let candles15m = [];
let candles1h = [];
let dayRangeState = {
    dayKey: null,
    high: null,
    low: null,
    open: null
};

function formatarTamanhoBytes(bytes) {
    const val = Number(bytes || 0);
    if (val < 1024) return `${val} B`;
    if (val < 1024 * 1024) return `${(val / 1024).toFixed(1)} KB`;
    if (val < 1024 * 1024 * 1024) return `${(val / (1024 * 1024)).toFixed(2)} MB`;
    return `${(val / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

function obterResumoArmazenamento() {
    let totalBytes = 0;
    try {
        if (fs.existsSync(TELEMETRY_STATE_FILE)) {
            totalBytes += fs.statSync(TELEMETRY_STATE_FILE).size;
        }
        if (fs.existsSync(SWINGS_PERSIST_FILE)) {
            totalBytes += fs.statSync(SWINGS_PERSIST_FILE).size;
        }
    } catch (_err) {
        // ignora erro de leitura pontual de stat
    }
    return {
        bytes: totalBytes,
        formattedSize: formatarTamanhoBytes(totalBytes),
        ticksCount: tickHistory.length,
        candles1mCount: candles1m.length,
        candles5mCount: candles5m.length,
        candles15mCount: candles15m.length,
        candles1hCount: candles1h.length
    };
}

function podarHistoricoTelemetria(keepHours) {
    const hours = Number(keepHours);
    if (!Number.isFinite(hours) || hours <= 0) {
        tickHistory = [];
        candles1m = [];
        candles5m = [];
        candles15m = [];
        candles1h = [];
        midPriceHistory = [];
        replaySessionBuffer = [];
    } else {
        const cutoffMs = Date.now() - (hours * 60 * 60 * 1000);
        const cutoffSec = Math.floor(cutoffMs / 1000);
        tickHistory = tickHistory
            .filter(t => t && Number(t.timeSec) >= cutoffSec)
            .slice(-MAX_TICK_HISTORY);
        candles1m = candles1m
            .filter(c => c && Number(c.startMs) >= cutoffMs)
            .slice(-MAX_CANDLES_1M_STORED);
        candles5m = candles5m
            .filter(c => c && Number(c.startMs) >= cutoffMs)
            .slice(-MAX_CANDLES_5M_STORED);
        candles15m = candles15m
            .filter(c => c && Number(c.startMs) >= cutoffMs)
            .slice(-MAX_CANDLES_15M_STORED);
        candles1h = candles1h
            .filter(c => c && Number(c.startMs) >= cutoffMs)
            .slice(-MAX_CANDLES_1H_STORED);
    }
    salvarEstadoTelemetriaJSON(true);
    return obterResumoArmazenamento();
}

let lastTelemetryPersistMs = 0;

function salvarEstadoTelemetriaJSON(force = false) {
    try {
        const now = Date.now();
        if (!force && now - lastTelemetryPersistMs < 3000) return;
        lastTelemetryPersistMs = now;

        if (!fs.existsSync(SWINGS_PERSIST_DIR)) {
            fs.mkdirSync(SWINGS_PERSIST_DIR, { recursive: true });
        }

        const payload = {
            utcDayKey: currentUtcDayKey || getUtcDayKey(new Date()),
            updatedAtIso: new Date(now).toISOString(),
            cvdRLUSD,
            totalVolumeRLUSDAcumulado,
            totalVolumeXRPAcumulado,
            vwapAtual,
            tradeHistory: Array.isArray(tradeHistory) ? tradeHistory.slice(0, 15) : [],
            tickHistory: Array.isArray(tickHistory) ? tickHistory.slice(-MAX_TICK_HISTORY) : [],
            candles1m: candles1m.slice(-MAX_CANDLES_1M_STORED),
            candles5m: candles5m.slice(-MAX_CANDLES_5M_STORED),
            candles15m: candles15m.slice(-MAX_CANDLES_15M_STORED),
            candles1h: candles1h.slice(-MAX_CANDLES_1H_STORED),
            dayRangeState,
            macroWhaleEvents: Array.isArray(macroWhaleEvents) ? macroWhaleEvents.slice(0, 100) : []
        };

        const tmpFile = `${TELEMETRY_STATE_FILE}.tmp`;
        fs.writeFileSync(tmpFile, JSON.stringify(payload), 'utf8');
        fs.renameSync(tmpFile, TELEMETRY_STATE_FILE);
    } catch (err) {
        console.error("[ERRO PERSISTENCIA TELEMETRIA JSON]", err.message);
    }
}

function carregarEstadoTelemetriaJSON() {
    const nowDate = new Date();
    const todayKey = getUtcDayKey(nowDate);
    const retentionCutoffMs = nowDate.getTime() - MAX_HISTORY_RETENTION_MS;
    const retentionCutoffSec = Math.floor(retentionCutoffMs / 1000);

    try {
        if (!fs.existsSync(TELEMETRY_STATE_FILE)) return;
        const raw = fs.readFileSync(TELEMETRY_STATE_FILE, 'utf8');
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== 'object') return;

        const macroCutoffMs = nowDate.getTime() - (24 * 60 * 60 * 1000);
        if (Array.isArray(parsed.macroWhaleEvents)) {
            macroWhaleEvents = parsed.macroWhaleEvents
                .filter(ev =>
                    ev &&
                    Number.isFinite(Number(ev.ts)) &&
                    Number(ev.ts) >= macroCutoffMs
                )
                .slice(0, 100);
        }

        if (Array.isArray(parsed.tickHistory)) {
            tickHistory = parsed.tickHistory
                .filter(t =>
                    t &&
                    Number.isFinite(Number(t.timeSec)) &&
                    Number(t.timeSec) >= retentionCutoffSec &&
                    Number.isFinite(Number(t.midPrice)) &&
                    Number(t.midPrice) > 0
                )
                .slice(-MAX_TICK_HISTORY);
        } else {
            tickHistory = [];
        }

        const filterContinuousCandles = (arr, maxLen) => {
            if (!Array.isArray(arr)) return [];
            return arr
                .filter(c => c && Number.isFinite(Number(c.startMs)) && Number(c.startMs) >= retentionCutoffMs)
                .slice(-maxLen);
        };

        candles1m = filterContinuousCandles(parsed.candles1m, MAX_CANDLES_1M_STORED);
        candles5m = filterContinuousCandles(parsed.candles5m, MAX_CANDLES_5M_STORED);
        candles15m = filterContinuousCandles(parsed.candles15m, MAX_CANDLES_15M_STORED);
        candles1h = filterContinuousCandles(parsed.candles1h, MAX_CANDLES_1H_STORED);

        if (parsed.dayRangeState && Number.isFinite(Number(parsed.dayRangeState.high)) && Number.isFinite(Number(parsed.dayRangeState.low))) {
            dayRangeState = {
                ...parsed.dayRangeState,
                dayKey: todayKey
            };
        } else {
            dayRangeState = {
                dayKey: null,
                high: null,
                low: null,
                open: null
            };
        }

        const hasSeededHistory =
            cvdRLUSD !== 0 ||
            totalVolumeRLUSDAcumulado !== 0 ||
            totalVolumeXRPAcumulado !== 0 ||
            vwapAtual > 0;

        if (!hasSeededHistory) {
            const parsedCvd = Number(parsed.cvdRLUSD);
            const parsedVolRlusd = Number(parsed.totalVolumeRLUSDAcumulado);
            const parsedVolXrp = Number(parsed.totalVolumeXRPAcumulado);
            const parsedVwap = Number(parsed.vwapAtual);

            if (Number.isFinite(parsedCvd)) cvdRLUSD = parsedCvd;
            if (Number.isFinite(parsedVolRlusd) && parsedVolRlusd >= 0) totalVolumeRLUSDAcumulado = parsedVolRlusd;
            if (Number.isFinite(parsedVolXrp) && parsedVolXrp >= 0) totalVolumeXRPAcumulado = parsedVolXrp;

            if (totalVolumeXRPAcumulado > 0 && totalVolumeRLUSDAcumulado > 0) {
                vwapAtual = totalVolumeRLUSDAcumulado / totalVolumeXRPAcumulado;
            } else if (Number.isFinite(parsedVwap) && parsedVwap > 0) {
                vwapAtual = parsedVwap;
            }
        }

        if (Array.isArray(parsed.tradeHistory) && parsed.tradeHistory.length > 0 && tradeHistory.length === 0) {
            tradeHistory = parsed.tradeHistory.slice(0, 15);
        }

        console.log(`[PERSISTENCIA TELEMETRIA] Carregados ${tickHistory.length} ticks e ${candles1m.length} velas 1m (modo contínuo ${todayKey}).`);
    } catch (err) {
        console.error("[ERRO LEITURA TELEMETRIA JSON]", err.message);
    }
}

function syncUtcCycle(nowDate = new Date()) {
    const dayKey = getUtcDayKey(nowDate);
    if (currentUtcDayKey === null) {
        currentUtcDayKey = dayKey;
    } else if (dayKey !== currentUtcDayKey) {
        currentUtcDayKey = dayKey;
        dailySwings = dailySwings.filter(item => item && item.utcDayKey === dayKey);
        if (dayRangeState && typeof dayRangeState === 'object') {
            dayRangeState.dayKey = dayKey;
            dayRangeState.high = null;
            dayRangeState.low = null;
            dayRangeState.open = null;
        }
        const retentionCutoffMs = nowDate.getTime() - MAX_HISTORY_RETENTION_MS;
        const retentionCutoffSec = Math.floor(retentionCutoffMs / 1000);
        candles1m = candles1m.filter(c => c && Number(c.startMs) >= retentionCutoffMs).slice(-MAX_CANDLES_1M_STORED);
        candles5m = candles5m.filter(c => c && Number(c.startMs) >= retentionCutoffMs).slice(-MAX_CANDLES_5M_STORED);
        candles15m = candles15m.filter(c => c && Number(c.startMs) >= retentionCutoffMs).slice(-MAX_CANDLES_15M_STORED);
        candles1h = candles1h.filter(c => c && Number(c.startMs) >= retentionCutoffMs).slice(-MAX_CANDLES_1H_STORED);
        tickHistory = tickHistory.filter(t => t && Number(t.timeSec) >= retentionCutoffSec).slice(-MAX_TICK_HISTORY);
        salvarEstadoSwingsJSON();
        salvarEstadoTelemetriaJSON(true);
    }
}

async function enviarAlertaTelegramSeAtivo(item) {
    if (!runtimeConfig.enableTelegramAlerts) return;
    const token = (process.env.TELEGRAM_BOT_TOKEN || "").trim();
    const chatId = (process.env.TELEGRAM_CHAT_ID || "").trim();
    if (!token || !chatId || typeof fetch !== "function") return;

    const sign = item.legMovePct >= 0 ? "+" : "";
    const text = `[XRPL TELEMETRY] ${item.kind} CONFIRMADO ($${Number(item.price).toFixed(4)}) | Perna: ${sign}${Number(item.legMovePct).toFixed(2)}% | Score: ${item.score}/${item.maxScore} | ${item.timeLabel}`;

    try {
        await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ chat_id: chatId, text })
        });
    } catch (_) {
        // Falha silenciosa para não impactar o loop de telemetria
    }
}

app.use(express.static('public'));

function parseOffer(offer) {
    const rawGets = offer.taker_gets_funded !== undefined ? offer.taker_gets_funded : offer.TakerGets;
    const rawPays = offer.taker_pays_funded !== undefined ? offer.taker_pays_funded : offer.TakerPays;

    const xrpRaw = typeof rawGets === 'string' ? rawGets : rawPays;
    const objRLUSD = typeof rawGets === 'object' && rawGets !== null ? rawGets : rawPays;

    const qttXRP = xrpRaw !== undefined && xrpRaw !== null ? parseFloat(xrpl.dropsToXrp(String(xrpRaw))) : 0;
    const valorRLUSD = objRLUSD && objRLUSD.value !== undefined ? parseFloat(objRLUSD.value) : 0;
    const precoUnitario = qttXRP > 0 && valorRLUSD > 0 ? (valorRLUSD / qttXRP) : 0;

    return {
        qttXRP: Number.isFinite(qttXRP) && qttXRP > 0 ? qttXRP : 0,
        valorRLUSD: Number.isFinite(valorRLUSD) && valorRLUSD > 0 ? valorRLUSD : 0,
        precoUnitario: Number.isFinite(precoUnitario) && precoUnitario > 0 ? precoUnitario : 0,
        account: typeof offer.Account === 'string' ? offer.Account.trim() : null,
        sequence: Number.isFinite(Number(offer.Sequence)) ? Number(offer.Sequence) : null
    };
}

function construirLivroVisual(bids, asks, trackedWallet = "", maxLevels = 20) {
    const walletNorm = typeof trackedWallet === 'string' ? trackedWallet.trim() : '';
    const slicedBids = Array.isArray(bids) ? bids.slice(0, maxLevels) : [];
    const slicedAsks = Array.isArray(asks) ? asks.slice(0, maxLevels) : [];

    let cumBidXrp = 0;
    let cumBidRlusd = 0;
    const parsedBids = slicedBids.map((offer, idx) => {
        const p = parseOffer(offer);
        cumBidXrp += p.qttXRP;
        cumBidRlusd += p.valorRLUSD;
        return {
            level: idx + 1,
            price: p.precoUnitario,
            volumeXrp: p.qttXRP,
            volumeRlusd: p.valorRLUSD,
            cumulativeXrp: cumBidXrp,
            cumulativeRlusd: cumBidRlusd,
            account: p.account,
            sequence: p.sequence,
            isOwnOrder: Boolean(walletNorm && p.account && p.account === walletNorm)
        };
    });

    let cumAskXrp = 0;
    let cumAskRlusd = 0;
    const parsedAsks = slicedAsks.map((offer, idx) => {
        const p = parseOffer(offer);
        cumAskXrp += p.qttXRP;
        cumAskRlusd += p.valorRLUSD;
        return {
            level: idx + 1,
            price: p.precoUnitario,
            volumeXrp: p.qttXRP,
            volumeRlusd: p.valorRLUSD,
            cumulativeXrp: cumAskXrp,
            cumulativeRlusd: cumAskRlusd,
            account: p.account,
            sequence: p.sequence,
            isOwnOrder: Boolean(walletNorm && p.account && p.account === walletNorm)
        };
    });

    const maxLevelXrp = Math.max(
        1,
        ...parsedBids.map(b => b.volumeXrp),
        ...parsedAsks.map(a => a.volumeXrp)
    );

    return {
        defaultTrackedWallet: walletNorm || null,
        maxLevelXrp,
        totalCumulativeBidXrp: cumBidXrp,
        totalCumulativeAskXrp: cumAskXrp,
        bids: parsedBids,
        asks: parsedAsks
    };
}

function calcularSlippage(offers, targetRLUSD, bestPrice, isBuy) {
    let rlusdRestante = targetRLUSD;
    let totalXRPObtido = 0;

    for (const offer of offers) {
        const parsed = parseOffer(offer);
        if (rlusdRestante <= 0) break;

        if (parsed.valorRLUSD <= rlusdRestante) {
            totalXRPObtido += parsed.qttXRP;
            rlusdRestante -= parsed.valorRLUSD;
        } else {
            const fracao = rlusdRestante / parsed.valorRLUSD;
            totalXRPObtido += parsed.qttXRP * fracao;
            rlusdRestante = 0;
        }
    }

    if (rlusdRestante > 0) {
        return { precoMedio: 0, slippagePercent: 0, semLiquidezSuficiente: true };
    }

    const precoMedio = targetRLUSD / totalXRPObtido;
    const slippagePercent = isBuy
        ? ((precoMedio - bestPrice) / bestPrice) * 100
        : ((bestPrice - precoMedio) / bestPrice) * 100;

    return { precoMedio, slippagePercent, semLiquidezSuficiente: false };
}

function processarTradeMeta(tx) {
    try {
        const meta = tx.meta || tx.metaData;
        if (!meta || meta.TransactionResult !== "tesSUCCESS") return null;

        const transactionData = tx.transaction || tx.tx_json || tx.tx || tx;
        if (transactionData.TransactionType !== "OfferCreate") return null;

        let side = null;
        let amountXRP = 0;
        let amountRLUSD = 0;
        let executionVenue = 'CLOB';

        if (typeof transactionData.TakerGets === 'string' && typeof transactionData.TakerPays === 'object') {
            if (transactionData.TakerPays.currency === config.CURRENCY_RLUSD && transactionData.TakerPays.issuer === config.RLUSD_ISSUER) {
                side = 'SELL';
            }
        } else if (typeof transactionData.TakerPays === 'string' && typeof transactionData.TakerGets === 'object') {
            if (transactionData.TakerGets.currency === config.CURRENCY_RLUSD && transactionData.TakerGets.issuer === config.RLUSD_ISSUER) {
                side = 'BUY';
            }
        }

        if (!side) return null;

        const affectedNodes = meta.AffectedNodes || [];
        let hasAmmNode = false;

        for (const node of affectedNodes) {
            const nodeData = node.ModifiedNode || node.DeletedNode;
            if (!nodeData) continue;

            if (nodeData.LedgerEntryType === "AMM") {
                hasAmmNode = true;
            }

            if (nodeData.LedgerEntryType === "Offer") {
                const previousFields = nodeData.PreviousFields;
                const finalFields = nodeData.FinalFields;

                if (previousFields && finalFields) {
                    let prevXRP = 0, finalXRP = 0;
                    let prevRLUSD = 0, finalRLUSD = 0;

                    if (
                        typeof previousFields.TakerGets === 'string' &&
                        typeof previousFields.TakerPays === 'object' &&
                        previousFields.TakerPays.currency === config.CURRENCY_RLUSD &&
                        previousFields.TakerPays.issuer === config.RLUSD_ISSUER
                    ) {
                        prevXRP = parseFloat(xrpl.dropsToXrp(previousFields.TakerGets));
                        finalXRP = finalFields.TakerGets ? parseFloat(xrpl.dropsToXrp(finalFields.TakerGets)) : 0;
                        prevRLUSD = parseFloat(previousFields.TakerPays.value);
                        finalRLUSD = finalFields.TakerPays ? parseFloat(finalFields.TakerPays.value) : 0;
                    } else if (
                        typeof previousFields.TakerPays === 'string' &&
                        typeof previousFields.TakerGets === 'object' &&
                        previousFields.TakerGets.currency === config.CURRENCY_RLUSD &&
                        previousFields.TakerGets.issuer === config.RLUSD_ISSUER
                    ) {
                        prevXRP = parseFloat(xrpl.dropsToXrp(previousFields.TakerPays));
                        finalXRP = finalFields.TakerPays ? parseFloat(finalFields.TakerPays.value) : 0;
                        prevRLUSD = parseFloat(previousFields.TakerGets.value);
                        finalRLUSD = finalFields.TakerGets ? parseFloat(finalFields.TakerGets.value) : 0;
                    }

                    const execXRP = Math.abs(prevXRP - finalXRP);
                    const execRLUSD = Math.abs(prevRLUSD - finalRLUSD);

                    if (execXRP > 0 && execRLUSD > 0) {
                        amountXRP += execXRP;
                        amountRLUSD += execRLUSD;
                    }
                }
            }
        }

        // Cruzamento direto via AMM (quando OfferCreate liquida contra pool AMM sem Offer CLOB)
        if (amountXRP === 0 && amountRLUSD === 0 && hasAmmNode && transactionData.Account) {
            let xrpDelta = 0;
            let rlusdDelta = 0;
            for (const node of affectedNodes) {
                const mod = node.ModifiedNode;
                if (!mod || !mod.PreviousFields || !mod.FinalFields) continue;
                if (mod.LedgerEntryType === "AccountRoot" && mod.FinalFields.Account === transactionData.Account && mod.PreviousFields.Balance) {
                    const prevDrops = Number(mod.PreviousFields.Balance);
                    const finalDrops = Number(mod.FinalFields.Balance);
                    const feeDrops = Number(transactionData.Fee || 0);
                    xrpDelta = Math.abs((finalDrops - prevDrops + feeDrops) / 1000000);
                }
                if (mod.LedgerEntryType === "RippleState" && mod.FinalFields.Balance && mod.PreviousFields.Balance) {
                    const lowAcc = mod.FinalFields.LowLimit?.issuer;
                    const highAcc = mod.FinalFields.HighLimit?.issuer;
                    const currency = mod.FinalFields.Balance.currency;
                    if (currency === config.CURRENCY_RLUSD && (lowAcc === transactionData.Account || highAcc === transactionData.Account)) {
                        rlusdDelta = Math.abs(Number(mod.FinalFields.Balance.value) - Number(mod.PreviousFields.Balance.value));
                    }
                }
            }
            if (xrpDelta > 0 && rlusdDelta > 0) {
                amountXRP = xrpDelta;
                amountRLUSD = rlusdDelta;
                executionVenue = 'AMM';
            }
        }

        // Ignora ordens passivas apenas inseridas no livro sem execução imediata
        if (amountXRP <= 0 || amountRLUSD <= 0) {
            return null;
        }

        if (amountXRP > 0 && amountRLUSD > 0) {
            const txHash = transactionData.hash || tx.hash || null;
            if (txHash) {
                if (!global.__xrplTelemetryProcessedHashes) {
                    global.__xrplTelemetryProcessedHashes = new Set();
                }
                if (global.__xrplTelemetryProcessedHashes.has(txHash)) {
                    return null;
                }
                global.__xrplTelemetryProcessedHashes.add(txHash);
                if (global.__xrplTelemetryProcessedHashes.size > 5000) {
                    const oldestHash = global.__xrplTelemetryProcessedHashes.values().next().value;
                    global.__xrplTelemetryProcessedHashes.delete(oldestHash);
                }
            }

            const rawDateSec = Number(transactionData.date ?? tx.date);
            const txDateObj = Number.isFinite(rawDateSec) && rawDateSec > 0
                ? new Date((rawDateSec + 946684800) * 1000)
                : (tx.close_time_iso ? new Date(tx.close_time_iso) : new Date());
            const txTsMs = !Number.isNaN(txDateObj.getTime()) ? txDateObj.getTime() : Date.now();

            const price = amountRLUSD / amountXRP;
            const whaleMin = Math.max(Number(runtimeConfig.whaleThresholdRlusd || 5000), 50);
            const isWhale = amountRLUSD >= whaleMin;

            const deltaRLUSD = side === 'BUY' ? amountRLUSD : -amountRLUSD;
            cvdRLUSD += deltaRLUSD;
            tradeEventsWindow.push({ ts: Date.now(), deltaRLUSD });

            if (!Array.isArray(global.__xrplDex24hWindow)) {
                global.__xrplDex24hWindow = [];
            }
            global.__xrplDex24hWindow.push({ ts: txTsMs, volumeRLUSD: amountRLUSD });
            const cutoff24h = Date.now() - WINDOW_24H_MS;
            while (global.__xrplDex24hWindow.length > 0 && global.__xrplDex24hWindow[0].ts < cutoff24h) {
                global.__xrplDex24hWindow.shift();
            }

            totalVolumeRLUSDAcumulado += amountRLUSD;
            totalVolumeXRPAcumulado += amountXRP;
            if (totalVolumeXRPAcumulado > 0) {
                vwapAtual = totalVolumeRLUSDAcumulado / totalVolumeXRPAcumulado;
            }

            const timestamp = txDateObj.toLocaleTimeString('pt-BR');

            return {
                timestamp,
                side,
                price,
                amountXRP,
                amountRLUSD,
                isWhale,
                cvdRLUSD,
                vwap: vwapAtual,
                hash: txHash
            };
        }
    } catch (e) {
        console.error("[ERRO PARSING TRADE]", e.message);
    }
    return null;
}

async function carregarHistoricoExecucoes() {
    console.log("[INICIALIZANDO] Carregando histórico de transações da XRPL...");
    const todayKey = getUtcDayKey(new Date());
    try {
        const response = await engine.client.request({
            command: "account_tx",
            account: config.RLUSD_ISSUER,
            limit: 60
        });

        const transactions = response.result.transactions || [];
        console.log(`[HISTÓRICO] ${transactions.length} transações recuperadas do emissor RLUSD.`);

        const sortedTx = transactions.reverse();
        let skippedOutOfDay = 0;

        for (const txData of sortedTx) {
            const txObj = txData.transaction || txData.tx_json || txData.tx || txData;
            const rawDateSec = Number(txObj?.date ?? txData.date);
            const txDate = Number.isFinite(rawDateSec) && rawDateSec > 0
                ? new Date((rawDateSec + 946684800) * 1000)
                : (txData.close_time_iso ? new Date(txData.close_time_iso) : null);

            if (txDate && !Number.isNaN(txDate.getTime()) && getUtcDayKey(txDate) !== todayKey) {
                skippedOutOfDay += 1;
                continue;
            }

            const trade = processarTradeMeta(txData);
            if (trade) {
                tradeHistory.unshift(trade);
                if (tradeHistory.length > 15) {
                    tradeHistory.pop();
                }
            }
        }

        console.log(`[HISTÓRICO CONCLUÍDO] ${tradeHistory.length} trades processados (ignorados fora do ciclo ${todayKey}: ${skippedOutOfDay}). CVD Inicial: $${cvdRLUSD.toFixed(2)} | VWAP Inicial: $${vwapAtual.toFixed(4)}`);
    } catch (err) {
        console.error("[FALHA NO CARREGAMENTO HISTÓRICO]", err.message);
    }
}

function calcularOBI(bids, asks, maxLevels = null, decayLambda = 0) {
    const bidSlice = maxLevels ? bids.slice(0, maxLevels) : bids;
    const askSlice = maxLevels ? asks.slice(0, maxLevels) : asks;

    let weightedBid = 0;
    let weightedAsk = 0;

    bidSlice.forEach((offer, idx) => {
        const parsed = parseOffer(offer);
        const weight = decayLambda > 0 ? Math.exp(-decayLambda * idx) : 1;
        weightedBid += parsed.valorRLUSD * weight;
    });

    askSlice.forEach((offer, idx) => {
        const parsed = parseOffer(offer);
        const weight = decayLambda > 0 ? Math.exp(-decayLambda * idx) : 1;
        weightedAsk += parsed.valorRLUSD * weight;
    });

    const total = weightedBid + weightedAsk;
    const buyPercent = total > 0 ? (weightedBid / total) * 100 : 50;
    const sellPercent = total > 0 ? (weightedAsk / total) * 100 : 50;

    return { buyPercent, sellPercent, weightedBid, weightedAsk };
}

function registrarFluxoLedger(tx) {
    const now = Date.now();
    const txData = tx.transaction || tx.tx_json || tx.tx || tx;
    const txType = txData.TransactionType;

    if (!txType) return;

    if (txType === "OfferCreate") {
        ledgerFlowEvents.push({ ts: now, type: "OFFER_CREATE" });
    } else if (txType === "OfferCancel") {
        ledgerFlowEvents.push({ ts: now, type: "OFFER_CANCEL" });
    } else if (txType === "Clawback") {
        ledgerFlowEvents.push({ ts: now, type: "CLAWBACK_TX" });
    } else if (
        txType === "AMMDeposit" ||
        txType === "AMMWithdraw" ||
        txType === "AMMCreate" ||
        txType === "AMMVote" ||
        txType === "AMMBid"
    ) {
        ledgerFlowEvents.push({ ts: now, type: "AMM_TX" });
    }

    ledgerFlowEvents = ledgerFlowEvents.filter(ev => now - ev.ts <= WINDOW_300S_MS);
}

function processarMovimentacaoMacroTx(tx) {
    try {
        const meta = tx.meta || tx.metaData;
        if (!meta || meta.TransactionResult !== "tesSUCCESS") return null;

        const txData = tx.transaction || tx.tx_json || tx.tx || tx;
        const txType = txData.TransactionType;
        if (txType !== "Payment" && txType !== "EscrowFinish") return null;

        const now = Date.now();
        const exchanges = config.KNOWN_EXCHANGE_WALLETS || {};
        const account = txData.Account || "";
        const destination = txData.Destination || "";
        const hasDestTag = txData.DestinationTag !== undefined && txData.DestinationTag !== null;

        if (txType === "EscrowFinish") {
            let releasedXrp = 0;
            const affectedNodes = meta.AffectedNodes || [];
            for (const node of affectedNodes) {
                const del = node.DeletedNode;
                if (del && del.LedgerEntryType === "Escrow" && del.FinalFields && typeof del.FinalFields.Amount === "string") {
                    releasedXrp += parseFloat(xrpl.dropsToXrp(del.FinalFields.Amount));
                }
            }
            if (releasedXrp <= 0) return null;

            const ev = {
                id: txData.hash || `escrow_${now}_${Math.random().toString(36).slice(2, 7)}`,
                ts: now,
                horario: new Date(now).toLocaleTimeString('pt-BR'),
                category: "ESCROW_RELEASE",
                asset: "XRP",
                amount: releasedXrp,
                venueLabel: exchanges[destination] || "Escrow XRPL",
                directionBias: "BEARISH_SUPPLY",
                summary: `Desbloqueio Escrow: ${releasedXrp.toLocaleString('pt-BR', { maximumFractionDigits: 0 })} XRP`
            };
            macroWhaleEvents.unshift(ev);
            macroWhaleEvents = macroWhaleEvents.filter(item => now - item.ts <= WINDOW_24H_MS).slice(0, 100);
            return ev;
        }

        // Ignora Payments híbridos que já cruzaram livro DEX (tratados em processarTradeMeta)
        if (txData.SendMax || txData.Paths) return null;

        const delivered = meta.delivered_amount || txData.Amount;
        if (!delivered) return null;

        let asset = null;
        let amount = 0;

        if (typeof delivered === "string") {
            asset = "XRP";
            amount = parseFloat(xrpl.dropsToXrp(delivered));
        } else if (
            typeof delivered === "object" &&
            delivered.currency === config.CURRENCY_RLUSD &&
            delivered.issuer === config.RLUSD_ISSUER
        ) {
            asset = "RLUSD";
            amount = parseFloat(delivered.value);
        }

        if (!asset || !Number.isFinite(amount) || amount <= 0) return null;

        // Detecção institucional direta de Mint / Burn no emissor RLUSD
        if (asset === "RLUSD" && (account === config.RLUSD_ISSUER || destination === config.RLUSD_ISSUER)) {
            const isMint = account === config.RLUSD_ISSUER;
            const ev = {
                id: txData.hash || `rlusd_${now}_${Math.random().toString(36).slice(2, 7)}`,
                ts: now,
                horario: new Date(now).toLocaleTimeString('pt-BR'),
                category: isMint ? "RLUSD_MINT" : "RLUSD_BURN",
                asset: "RLUSD",
                amount,
                venueLabel: "Ripple RLUSD Treasury",
                directionBias: isMint ? "BULLISH_LIQUIDITY" : "BEARISH_LIQUIDITY",
                summary: `${isMint ? "Emissão (Mint)" : "Resgate (Burn)"} RLUSD: $${amount.toLocaleString('pt-BR', { maximumFractionDigits: 2 })}`
            };
            macroWhaleEvents.unshift(ev);
            macroWhaleEvents = macroWhaleEvents.filter(item => now - item.ts <= WINDOW_24H_MS).slice(0, 100);
            return ev;
        }

        const threshold = asset === "XRP"
            ? Number(runtimeConfig.whaleThresholdXrp || 25000)
            : Number(runtimeConfig.whaleThresholdRlusd || 5000);

        if (amount < threshold) return null;

        const srcExchange = exchanges[account] || null;
        const dstExchange = exchanges[destination] || null;

        let category = "WHALE_TRANSFER";
        let venueLabel = "Carteira Privada";
        let directionBias = "NEUTRAL_TRANSFER";

        if (dstExchange && !srcExchange) {
            category = "CEX_INFLOW";
            venueLabel = dstExchange;
            directionBias = asset === "XRP" ? "BEARISH_INFLOW" : "BULLISH_BUYING_POWER";
        } else if (srcExchange && !dstExchange) {
            category = "CEX_OUTFLOW";
            venueLabel = srcExchange;
            directionBias = asset === "XRP" ? "BULLISH_HOLD" : "NEUTRAL_WITHDRAW";
        } else if (!srcExchange && !dstExchange && hasDestTag) {
            category = "CEX_INFLOW";
            venueLabel = "Corretora (DestTag)";
            directionBias = asset === "XRP" ? "BEARISH_INFLOW" : "BULLISH_BUYING_POWER";
        }

        const amountFormatted = asset === "XRP"
            ? `${amount.toLocaleString('pt-BR', { maximumFractionDigits: 0 })} XRP`
            : `$${amount.toLocaleString('pt-BR', { maximumFractionDigits: 0 })} RLUSD`;

        const ev = {
            id: txData.hash || `whale_${now}_${Math.random().toString(36).slice(2, 7)}`,
            ts: now,
            horario: new Date(now).toLocaleTimeString('pt-BR'),
            category,
            asset,
            amount,
            venueLabel,
            directionBias,
            summary: `${category} (${venueLabel}): ${amountFormatted}`
        };

        macroWhaleEvents.unshift(ev);
        macroWhaleEvents = macroWhaleEvents.filter(item => now - item.ts <= WINDOW_24H_MS).slice(0, 100);
        return ev;
    } catch (_) {
        return null;
    }
}

function resumirMovimentacoesMacro() {
    const now = Date.now();
    macroWhaleEvents = macroWhaleEvents.filter(item => now - item.ts <= WINDOW_24H_MS);
    const recent1h = macroWhaleEvents.filter(item => now - item.ts <= WINDOW_1H_MS);

    let cexInflowXrp1h = 0;
    let cexOutflowXrp1h = 0;
    let cexInflowRlusd1h = 0;
    let rlusdMint24h = 0;
    let rlusdBurn24h = 0;
    let escrowReleased24h = 0;

    for (const ev of recent1h) {
        if (ev.category === "CEX_INFLOW" && ev.asset === "XRP") cexInflowXrp1h += ev.amount;
        else if (ev.category === "CEX_OUTFLOW" && ev.asset === "XRP") cexOutflowXrp1h += ev.amount;
        else if (ev.category === "CEX_INFLOW" && ev.asset === "RLUSD") cexInflowRlusd1h += ev.amount;
    }

    for (const ev of macroWhaleEvents) {
        if (ev.category === "RLUSD_MINT") rlusdMint24h += ev.amount;
        else if (ev.category === "RLUSD_BURN") rlusdBurn24h += ev.amount;
        else if (ev.category === "ESCROW_RELEASE") escrowReleased24h += ev.amount;
    }

    return {
        cexInflowXrp1h,
        cexOutflowXrp1h,
        cexNetflowXrp1h: cexInflowXrp1h - cexOutflowXrp1h,
        cexInflowRlusd1h,
        rlusdMint24h,
        rlusdBurn24h,
        escrowReleased24h,
        recentEvents: macroWhaleEvents.slice(0, 100)
    };
}

function resumirFluxoLedger() {
    const now = Date.now();
    ledgerFlowEvents = ledgerFlowEvents.filter(ev => now - ev.ts <= WINDOW_300S_MS);
    const events60s = ledgerFlowEvents.filter(ev => now - ev.ts <= WINDOW_60S_MS);
    const events15s = ledgerFlowEvents.filter(ev => now - ev.ts <= 15000);

    let offerCreateCount = 0;
    let offerCancelCount = 0;
    let offerCancel15s = 0;
    let ammTxCount = 0;
    let clawbackTxCount = 0;

    for (const ev of events60s) {
        if (ev.type === "OFFER_CREATE") offerCreateCount++;
        else if (ev.type === "OFFER_CANCEL") offerCancelCount++;
        else if (ev.type === "AMM_TX") ammTxCount++;
        else if (ev.type === "CLAWBACK_TX") clawbackTxCount++;
    }
    for (const ev of events15s) {
        if (ev.type === "OFFER_CANCEL") offerCancel15s++;
    }

    const totalOffers = offerCreateCount + offerCancelCount;
    const offerCancelRatio = totalOffers > 0 ? (offerCancelCount / totalOffers) * 100 : 0;
    const cancelSpike = offerCancel15s >= 5 && offerCancelCount > 0 && (offerCancel15s / offerCancelCount) >= 0.50;

    return {
        offerCreateCount,
        offerCancelCount,
        offerCancel15s,
        offerCancelRatio,
        cancelSpike,
        ammTxCount,
        clawbackTxCount
    };
}

function avaliarCvdEAbsorcao(midPrice) {
    const now = Date.now();
    const WINDOW_30S_MS = 30 * 1000;
    tradeEventsWindow = tradeEventsWindow.filter(ev => now - ev.ts <= WINDOW_300S_MS);
    midPriceHistory.push({ ts: now, price: midPrice });
    midPriceHistory = midPriceHistory.filter(pt => now - pt.ts <= WINDOW_300S_MS);

    let cvd30s = 0;
    let cvdPrev30s = 0;
    let cvd60s = 0;
    let cvd300s = 0;
    let buyVol60s = 0;
    let sellVol60s = 0;

    for (const ev of tradeEventsWindow) {
        const ageMs = now - ev.ts;
        cvd300s += ev.deltaRLUSD;
        if (ageMs <= WINDOW_60S_MS) {
            cvd60s += ev.deltaRLUSD;
            if (ageMs <= WINDOW_30S_MS) {
                cvd30s += ev.deltaRLUSD;
            } else {
                cvdPrev30s += ev.deltaRLUSD;
            }
            if (ev.deltaRLUSD > 0) buyVol60s += ev.deltaRLUSD;
            else sellVol60s += Math.abs(ev.deltaRLUSD);
        }
    }

    const totalVol60s = buyVol60s + sellVol60s;
    const minVpinVolRlusd = 150;
    const vpinProxy60s = totalVol60s >= minVpinVolRlusd
        ? (Math.abs(buyVol60s - sellVol60s) / totalVol60s) * 100
        : (totalVol60s > 0 ? ((Math.abs(buyVol60s - sellVol60s) / minVpinVolRlusd) * 100) : 0);
    const cvdSlope = cvd30s - cvdPrev30s;

    const price60sAgoObj = midPriceHistory.find(pt => now - pt.ts <= WINDOW_60S_MS) || midPriceHistory[0];
    const price30sAgoObj = midPriceHistory.find(pt => now - pt.ts <= WINDOW_30S_MS) || price60sAgoObj;
    const p60 = price60sAgoObj ? Number(price60sAgoObj.price) : NaN;
    const p30 = price30sAgoObj ? Number(price30sAgoObj.price) : NaN;
    const hasP60 = Number.isFinite(p60) && p60 > 0;
    const hasP30 = Number.isFinite(p30) && p30 > 0;

    const priceDelta60s = hasP60 ? ((midPrice - p60) / p60) * 100 : 0;
    const priceDelta30s = hasP30 ? ((midPrice - p30) / p30) * 100 : 0;
    const prior30sDelta = hasP60 && hasP30 ? ((p30 - p60) / p60) * 100 : 0;

    const velocityAcceleration = priceDelta30s - prior30sDelta;
    const upVelocityDecaying = priceDelta60s > 0.04 && prior30sDelta > 0 && priceDelta30s < prior30sDelta * 0.55;
    const downVelocityDecaying = priceDelta60s < -0.04 && prior30sDelta < 0 && priceDelta30s > prior30sDelta * 0.55;

    const minAbsorptionVolRlusd = 250;
    let signalAbsorptionDivergence = "NEUTRAL";
    if (totalVol60s >= minAbsorptionVolRlusd && cvd60s > 500 && priceDelta60s <= 0.02) {
        signalAbsorptionDivergence = "BULLISH_ABSORPTION";
    } else if (totalVol60s >= minAbsorptionVolRlusd && cvd60s < -500 && priceDelta60s >= -0.02) {
        signalAbsorptionDivergence = "BEARISH_ABSORPTION";
    } else if (priceDelta60s > 0.15 && cvd60s < -250) {
        signalAbsorptionDivergence = "BEARISH_DIVERGENCE";
    } else if (priceDelta60s < -0.15 && cvd60s > 250) {
        signalAbsorptionDivergence = "BULLISH_DIVERGENCE";
    }

    return {
        cvd30s,
        cvd60s,
        cvd300s,
        cvdSlope,
        vpinProxy60s,
        priceDelta30s,
        priceDelta60s,
        velocityAcceleration,
        upVelocityDecaying,
        downVelocityDecaying,
        signalAbsorptionDivergence
    };
}

function detectarParedesLiquidez(bids, asks, midPrice) {
    const analyzeSide = (offers, side) => {
        const slice = (offers || []).slice(0, 20).map(parseOffer).filter(o => o.valorRLUSD > 0 && o.precoUnitario > 0);
        if (slice.length === 0 || !midPrice || midPrice <= 0) return null;

        const avgRlusd = slice.reduce((acc, o) => acc + o.valorRLUSD, 0) / slice.length;
        const minWallRlusd = Math.max(avgRlusd * 2.5, 2500);

        let strongest = null;
        for (const o of slice) {
            if (o.valorRLUSD >= minWallRlusd) {
                if (!strongest || o.valorRLUSD > strongest.valorRLUSD) {
                    strongest = o;
                }
            }
        }
        if (!strongest) return null;

        const distPct = (Math.abs(strongest.precoUnitario - midPrice) / midPrice) * 100;
        return {
            side,
            price: strongest.precoUnitario,
            amountXrp: strongest.qttXRP,
            amountRlusd: strongest.valorRLUSD,
            distPct,
            isNear: distPct <= 0.25
        };
    };

    return {
        bidWall: analyzeSide(bids, 'BID'),
        askWall: analyzeSide(asks, 'ASK')
    };
}

let externalRefCache = { price: null, source: null, updatedAtMs: 0 };

let externalSpotHistory = [];

function registrarHistoricoSpotGlobal(spotPrice, nowMs = Date.now()) {
    if (!Number.isFinite(spotPrice) || spotPrice <= 0) return;
    const last = externalSpotHistory[externalSpotHistory.length - 1];
    if (!last || (nowMs - last.ts) >= 5000 || Math.abs(spotPrice - last.price) > 0) {
        externalSpotHistory.push({ ts: nowMs, price: spotPrice });
    }
    externalSpotHistory = externalSpotHistory.filter(item => (nowMs - item.ts) <= WINDOW_24H_MS);
}

async function obterReferenciaExternaXRP(localMidPrice) {
    const now = Date.now();
    if (externalRefCache.price && now - externalRefCache.updatedAtMs < 10000) {
        registrarHistoricoSpotGlobal(externalRefCache.price, now);
        return calcularConfluencia(localMidPrice, externalRefCache);
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 2000);

    try {
        const res = await fetch("https://api.coinbase.com/v2/prices/XRP-USD/spot", {
            signal: controller.signal
        });
        if (res.ok) {
            const json = await res.json();
            const spot = parseFloat(json?.data?.amount);
            if (Number.isFinite(spot) && spot > 0) {
                externalRefCache = { price: spot, source: "Coinbase XRP-USD", updatedAtMs: now };
                registrarHistoricoSpotGlobal(spot, now);
            }
        }
    } catch (_) {
        // Falha silenciosa para não bloquear a telemetria XRPL
    } finally {
        clearTimeout(timer);
    }

    return calcularConfluencia(localMidPrice, externalRefCache);
}

function calcularConfluencia(localMidPrice, ref) {
    if (!ref.price || !localMidPrice) {
        return {
            price: null,
            source: null,
            diffPercent: null,
            status: "NO_REF"
        };
    }
    const diffPercent = ((localMidPrice - ref.price) / ref.price) * 100;
    let status = "ALIGNED";
    if (diffPercent > 0.4) status = "LOCAL_PREMIUM";
    else if (diffPercent < -0.4) status = "LOCAL_DISCOUNT";

    return {
        price: ref.price,
        source: ref.source,
        diffPercent,
        status
    };
}

function avaliarReguaMacroGlobal({
    spotPrice,
    spotHistory = [],
    dayRange = null,
    macroSummary = {},
    macroOnChain = {},
    externalConfluence = {},
    timestampMs = Date.now()
}) {
    const currentPrice = Number(spotPrice);
    if (!Number.isFinite(currentPrice) || currentPrice <= 0) {
        return {
            signal: "MACRO_NEUTRAL",
            score: 0,
            maxScore: 6,
            direction: "NEUTRAL",
            progressPct: 50,
            preExhaustionPct: 0,
            stage: "AGUARDANDO_SPOT_GLOBAL",
            macroHigh: null,
            macroLow: null,
            corridorPct: 0,
            bounceFromLowPct: 0,
            drawdownFromHighPct: 0,
            netflowXrp1h: 0,
            rlusdInflow1h: 0,
            recentBullishFlow15m: 0,
            recentBearishFlow15m: 0,
            headline: "Aguardando referência de preço spot global para calcular a trajetória macro."
        };
    }

    const recentSamples = (Array.isArray(spotHistory) ? spotHistory : [])
        .filter(p => p && Number.isFinite(Number(p.price)) && Number(p.price) > 0 && (timestampMs - Number(p.ts || timestampMs)) <= WINDOW_24H_MS)
        .map(p => Number(p.price));

    let macroHigh = recentSamples.length > 0 ? Math.max(...recentSamples, currentPrice) : currentPrice;
    let macroLow = recentSamples.length > 0 ? Math.min(...recentSamples, currentPrice) : currentPrice;

    if (dayRange && Number.isFinite(Number(dayRange.high)) && Number(dayRange.high) > macroHigh) {
        macroHigh = Number(dayRange.high);
    }
    if (dayRange && Number.isFinite(Number(dayRange.low)) && Number(dayRange.low) > 0 && Number(dayRange.low) < macroLow) {
        macroLow = Number(dayRange.low);
    }

    const span = Math.max(macroHigh - macroLow, currentPrice * 0.0025);
    const rawPosPct = ((currentPrice - macroLow) / span) * 100;
    const progressPct = Math.max(0, Math.min(100, Math.round(rawPosPct)));
    const corridorPct = macroLow > 0 ? Number((((macroHigh - macroLow) / macroLow) * 100).toFixed(2)) : 0;
    const bounceFromLowPct = macroLow > 0 ? Number((((currentPrice - macroLow) / macroLow) * 100).toFixed(2)) : 0;
    const drawdownFromHighPct = macroHigh > 0 ? Number((((macroHigh - currentPrice) / macroHigh) * 100).toFixed(2)) : 0;

    const netflowXrp1h = Number(macroSummary?.cexNetflowXrp1h || 0);
    const rlusdInflow1h = Number(macroSummary?.cexInflowRlusd1h || 0);
    const rlusdMint24h = Number(macroSummary?.rlusdMint24h || 0);
    const rlusdBurn24h = Number(macroSummary?.rlusdBurn24h || 0);
    const recentEvents = Array.isArray(macroSummary?.recentEvents) ? macroSummary.recentEvents : [];

    const FIFTEEN_MIN_MS = 15 * 60 * 1000;
    let recentBullishFlow15m = 0;
    let recentBearishFlow15m = 0;

    for (const ev of recentEvents) {
        if (!ev || (timestampMs - Number(ev.ts || 0)) > FIFTEEN_MIN_MS) continue;
        const usdEq = ev.asset === "RLUSD" ? Number(ev.amount || 0) : Number(ev.amount || 0) * currentPrice;
        const evBias = String(ev.directionBias || ev.bias || "");
        if (evBias === "BULLISH_HOLD" || evBias === "BULLISH_BUYING_POWER" || evBias === "BULLISH_SUPPLY") {
            recentBullishFlow15m += usdEq;
        } else if (evBias === "BEARISH_INFLOW" || evBias === "BEARISH_SUPPLY") {
            recentBearishFlow15m += usdEq;
        }
    }

    const isBottomRegion = progressPct <= 45;
    const isTopRegion = progressPct >= 55;
    const direction = isBottomRegion ? "DOWN" : isTopRegion ? "UP" : (netflowXrp1h > 0 ? "DOWN" : "UP");

    let score = 0;
    if (isBottomRegion) {
        if (progressPct <= 25 && corridorPct >= 0.35) score += 1;
        if (netflowXrp1h <= -100000 || (rlusdInflow1h >= 1000000 && rlusdInflow1h > Math.max(0, netflowXrp1h * currentPrice))) score += 1;
        if (rlusdInflow1h >= 500000 || rlusdMint24h > rlusdBurn24h) score += 1;
        if (recentBullishFlow15m > recentBearishFlow15m && recentBullishFlow15m >= 100000) score += 1;
        if (bounceFromLowPct >= 0.15) score += 1;
        if (Number(externalConfluence?.diffPercent || 0) <= 0.05) score += 1;
    } else {
        if (progressPct >= 75 && corridorPct >= 0.35) score += 1;
        if (netflowXrp1h >= 150000) score += 1;
        if (rlusdInflow1h < 250000 || rlusdBurn24h > rlusdMint24h) score += 1;
        if (recentBearishFlow15m > recentBullishFlow15m && recentBearishFlow15m >= 150000) score += 1;
        if (drawdownFromHighPct >= 0.15) score += 1;
        if (Number(externalConfluence?.diffPercent || 0) >= -0.05) score += 1;
    }

    const extremityPct = isBottomRegion ? (100 - progressPct) : progressPct;
    const preExhaustionPct = Math.max(0, Math.min(100, Math.round((extremityPct * 0.5) + ((score / 6) * 50))));

    let stage = "ZONA_MEDIA_MACRO";
    if (progressPct <= 18) stage = "ZONA_QUENTE_SUPORTE_GLOBAL";
    else if (progressPct <= 38) stage = "TRANSICAO_SUPORTE_GLOBAL";
    else if (progressPct >= 82) stage = "ZONA_FRIA_RESISTENCIA_GLOBAL";
    else if (progressPct >= 62) stage = "TRANSICAO_RESISTENCIA_GLOBAL";

    let signal = "MACRO_NEUTRAL";
    if (isBottomRegion && score >= 4) signal = "MACRO_BUY_EXHAUSTION";
    else if (!isBottomRegion && score >= 4) signal = "MACRO_SELL_EXHAUSTION";
    else if (isBottomRegion && score === 3) signal = "MACRO_WATCH_BOTTOM";
    else if (!isBottomRegion && score === 3) signal = "MACRO_WATCH_TOP";

    let headline = "Fluxo institucional equilibrado no corredor global; aguardar acúmulo direcional.";
    if (signal === "MACRO_BUY_EXHAUSTION") {
        headline = `Exaustão vendedora macro (${score}/6): absorção institucional próxima ao suporte global ($${macroLow.toFixed(5)}).`;
    } else if (signal === "MACRO_SELL_EXHAUSTION") {
        headline = `Exaustão compradora macro (${score}/6): distribuição CEX ativa próxima à resistência global ($${macroHigh.toFixed(5)}).`;
    } else if (signal === "MACRO_WATCH_BOTTOM") {
        headline = `Pré-exaustão de fundo macro (${score}/6): poder de compra RLUSD/saques CEX em formação.`;
    } else if (signal === "MACRO_WATCH_TOP") {
        headline = `Pré-exaustão de topo macro (${score}/6): entradas de XRP em corretoras pressionando o topo global.`;
    }

    return {
        signal,
        score,
        maxScore: 6,
        direction,
        progressPct,
        preExhaustionPct,
        stage,
        macroHigh,
        macroLow,
        corridorPct,
        bounceFromLowPct,
        drawdownFromHighPct,
        netflowXrp1h,
        rlusdInflow1h,
        recentBullishFlow15m: Math.round(recentBullishFlow15m),
        recentBearishFlow15m: Math.round(recentBearishFlow15m),
        headline
    };
}

function calcularConfluenciaDualScale(macroRadar, microRadar) {
    const macroScore = Number(macroRadar?.score || 0);
    const microScore = Number(microRadar?.score || 0);
    const macroSig = String(macroRadar?.signal || "MACRO_NEUTRAL");
    const microSig = String(microRadar?.signal || "NEUTRAL");
    const microEarly = String(microRadar?.earlyWarningState || "NEUTRAL");

    const macroBull = macroSig === "MACRO_BUY_EXHAUSTION" || macroSig === "MACRO_WATCH_BOTTOM";
    const macroBear = macroSig === "MACRO_SELL_EXHAUSTION" || macroSig === "MACRO_WATCH_TOP";
    const microBull = microSig === "BUY_REVERSAL_EXHAUSTION" || microEarly === "WATCH_BOTTOM_REVERSAL" || microEarly === "CONFIRMED_BOTTOM_REVERSAL";
    const microBear = microSig === "SELL_REVERSAL_EXHAUSTION" || microEarly === "WATCH_TOP_REVERSAL" || microEarly === "CONFIRMED_TOP_REVERSAL";

    if (macroBull && microBull && macroScore >= 4 && microScore >= 4) {
        return {
            alignment: "ALIGNED_BUY",
            badgeLabel: "CONFLUÊNCIA PLENA DE COMPRA · COTA 100%",
            quotaAllocationPct: 100,
            tone: "bull",
            guidance: "Macro Global e Micro DEX confirmam exaustão de fundo simultânea; janela ótima para recompra integral de cota."
        };
    }
    if (macroBear && microBear && macroScore >= 4 && microScore >= 4) {
        return {
            alignment: "ALIGNED_SELL",
            badgeLabel: "CONFLUÊNCIA PLENA DE VENDA · COTA 100%",
            quotaAllocationPct: 100,
            tone: "bear",
            guidance: "Macro Global e Micro DEX confirmam exaustão de topo simultânea; janela ótima para realização/venda de cota."
        };
    }
    if ((macroBull && microBear) || (macroBear && microBull)) {
        return {
            alignment: "DIVERGENT_CAUTION",
            badgeLabel: "DIVERGÊNCIA MACRO × MICRO · CAUTELA (0%)",
            quotaAllocationPct: 0,
            tone: "warn",
            guidance: "Escala local oposta ao fluxo institucional global; evitar entradas agressivas até alinhamento das réguas."
        };
    }
    if (macroBull && microBull) {
        return {
            alignment: "PARTIAL_ALIGNED_BUY",
            badgeLabel: "ALINHAMENTO MACRO + PRÉ-MICRO · COTA TÁTICA 40%",
            quotaAllocationPct: 40,
            tone: "bull",
            guidance: "Macro Global e pré-exaustão Micro apontam fundo na mesma direção; entrada tática de 40% aguardando confirmação plena (4/6)."
        };
    }
    if (macroBear && microBear) {
        return {
            alignment: "PARTIAL_ALIGNED_SELL",
            badgeLabel: "ALINHAMENTO MACRO + PRÉ-MICRO · COTA TÁTICA 40%",
            quotaAllocationPct: 40,
            tone: "bear",
            guidance: "Macro Global e pré-exaustão Micro apontam topo na mesma direção; realização parcial de 40% aguardando confirmação plena (4/6)."
        };
    }
    if (macroBull && !microBull) {
        return {
            alignment: "MACRO_PRIMING_BUY",
            badgeLabel: "MACRO PREPARANDO FUNDO · AGUARDAR GATILHO MICRO",
            quotaAllocationPct: 0,
            tone: "info",
            guidance: "Absorção institucional detectada no painel global; aguarde a Régua Micro confirmar gatilho local para comprar."
        };
    }
    if (macroBear && !microBear) {
        return {
            alignment: "MACRO_PRIMING_SELL",
            badgeLabel: "MACRO PRESSIONANDO TOPO · PROTEGER COTAS",
            quotaAllocationPct: 0,
            tone: "warn",
            guidance: "Fluxo global indica distribuição em corretoras; evite novas compras e prepare proteção se o Micro virar."
        };
    }
    if (microBull || microBear) {
        return {
            alignment: "MICRO_ONLY_TACTICAL",
            badgeLabel: "SINAL APENAS MICRO · COTA TÁTICA 40%",
            quotaAllocationPct: 40,
            tone: "info",
            guidance: "Exaustão detectada apenas no livro local da DEX com Macro neutro; operar cota reduzida com alvo curto na VWAP."
        };
    }
    return {
        alignment: "NEUTRAL_WAIT",
        badgeLabel: "AGUARDANDO EXAUSTÃO DUAL-SCALE · COTA 0%",
        quotaAllocationPct: 0,
        tone: "neutral",
        guidance: "Nenhuma das escalas atingiu região de exaustão confirmada; manter cota em espera."
    };
}

let macroOnChainState = {
    updatedAtMs: 0,
    rlusdCirculatingSupply: null,
    xrpTotalGenesis: config.XRP_TOTAL_GENESIS || 100000000000,
    xrpEscrowLocked: null,
    xrpCirculatingEstimated: null,
    xrpCexReservesTracked: null,
    xrpSelfCustodyHoldEstimated: null,
    cexSharePct: null,
    holdSharePct: null,
    globalVolume24hUsd: null,
    dexVolume24hRlusd: 0,
    dexGlobalSharePct: null,
    sourceStatus: "INITIALIZING"
};

let isMacroWorkerRunning = false;
let wellKnownCatalogCache = {
    fetchedAtMs: 0,
    rippleAccounts: [],
    cexAccounts: [],
    cexNameByAddress: {}
};

async function obterCatalogoInstitucionalXrpl() {
    const now = Date.now();
    const SIX_HOURS_MS = 6 * 60 * 60 * 1000;
    if (wellKnownCatalogCache.fetchedAtMs > 0 && (now - wellKnownCatalogCache.fetchedAtMs) < SIX_HOURS_MS && wellKnownCatalogCache.rippleAccounts.length > 0) {
        return wellKnownCatalogCache;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 4000);
    try {
        const res = await fetch("https://api.xrpscan.com/api/v1/names/well-known", {
            signal: controller.signal
        });
        if (res.ok) {
            const rawList = await res.json();
            const list = Array.isArray(rawList) ? rawList : [];
            const rippleAccounts = list
                .filter(item => /^ripple$/i.test(String(item?.name || "").trim()) && typeof item?.account === "string")
                .map(item => item.account.trim());

            const cexRegex = /(binance|coinbase|kraken|upbit|bitstamp|okx|bybit|uphold|bitfinex|crypto\.com|gemini)/i;
            const cexAccounts = [];
            const cexNameByAddress = {};

            for (const item of list) {
                const acc = typeof item?.account === "string" ? item.account.trim() : "";
                const name = String(item?.name || "").trim();
                if (!acc || !cexRegex.test(name)) continue;
                cexNameByAddress[acc] = name;
                if (item?.verified === true) {
                    cexAccounts.push(acc);
                }
            }

            if (rippleAccounts.length > 0) {
                wellKnownCatalogCache = {
                    fetchedAtMs: now,
                    rippleAccounts: Array.from(new Set(rippleAccounts)),
                    cexAccounts: Array.from(new Set(cexAccounts)),
                    cexNameByAddress
                };
                Object.assign(config.KNOWN_EXCHANGE_WALLETS, cexNameByAddress);
                return wellKnownCatalogCache;
            }
        }
    } catch (_) {
    } finally {
        clearTimeout(timer);
    }

    return {
        fetchedAtMs: wellKnownCatalogCache.fetchedAtMs,
        rippleAccounts: Array.isArray(config.RIPPLE_ESCROW_ACCOUNTS) ? config.RIPPLE_ESCROW_ACCOUNTS : [],
        cexAccounts: Object.keys(config.KNOWN_EXCHANGE_WALLETS || {}),
        cexNameByAddress: config.KNOWN_EXCHANGE_WALLETS || {}
    };
}

async function executarEmLotes(items, chunkSize, workerFn) {
    for (let i = 0; i < items.length; i += chunkSize) {
        const slice = items.slice(i, i + chunkSize);
        await Promise.all(slice.map(workerFn));
    }
}

async function atualizarContextoMacroOnChain(force = false) {
    const now = Date.now();
    if (isMacroWorkerRunning) return macroOnChainState;
    if (!force && macroOnChainState.updatedAtMs > 0 && (now - macroOnChainState.updatedAtMs) < 60000) {
        return macroOnChainState;
    }

    isMacroWorkerRunning = true;
    try {
        let rlusdSupply = macroOnChainState.rlusdCirculatingSupply;
        let escrowLockedXrp = macroOnChainState.xrpEscrowLocked;
        let cexTrackedXrp = macroOnChainState.xrpCexReservesTracked;
        let globalVolUsd = macroOnChainState.globalVolume24hUsd;
        let ledgerOk = false;

        if (engine.client && engine.client.isConnected()) {
            const catalog = await obterCatalogoInstitucionalXrpl();

            // 1. Supply Circulante de RLUSD diretamente do emissor oficial
            try {
                const gwRes = await engine.client.request({
                    command: "gateway_balances",
                    account: config.RLUSD_ISSUER,
                    strict: true
                });
                const obligations = gwRes?.result?.obligations || {};
                const rawSupply = obligations[config.RLUSD_ASCII] || obligations[config.CURRENCY_RLUSD] || null;
                if (rawSupply !== null && Number.isFinite(Number(rawSupply))) {
                    rlusdSupply = Math.abs(Number(rawSupply));
                    ledgerOk = true;
                }
            } catch (_) { }

            // 2. XRP bloqueado em contratos Escrow nas contas oficiais da Ripple (lotes paralelos + marker)
            try {
                const escrowAccounts = catalog.rippleAccounts || [];
                let sumEscrowDrops = 0;
                let queriedAnyEscrow = false;
                await executarEmLotes(escrowAccounts, 15, async (acc) => {
                    try {
                        let marker = undefined;
                        let pageGuard = 0;
                        do {
                            const reqPayload = {
                                command: "account_objects",
                                account: acc,
                                type: "escrow",
                                limit: 200
                            };
                            if (marker) {
                                reqPayload.marker = marker;
                            }
                            const objRes = await engine.client.request(reqPayload);
                            const objs = objRes?.result?.account_objects || [];
                            queriedAnyEscrow = true;
                            for (const obj of objs) {
                                if (typeof obj.Amount === "string") {
                                    sumEscrowDrops += Number(obj.Amount);
                                }
                            }
                            marker = objRes?.result?.marker;
                            pageGuard += 1;
                        } while (marker && pageGuard < 10);
                    } catch (_) { }
                });
                if (queriedAnyEscrow && sumEscrowDrops > 0) {
                    escrowLockedXrp = Number(xrpl.dropsToXrp(String(Math.round(sumEscrowDrops))));
                    ledgerOk = true;
                }
            } catch (_) { }

            // 3. Reservas conhecidas de XRP em carteiras verificadas de corretoras (CEX)
            try {
                const cexAddresses = catalog.cexAccounts || [];
                let sumCexDrops = 0;
                let queriedAnyCex = false;
                await executarEmLotes(cexAddresses, 15, async (addr) => {
                    try {
                        const infoRes = await engine.client.request({
                            command: "account_info",
                            account: addr,
                            ledger_index: "validated"
                        });
                        const bal = infoRes?.result?.account_data?.Balance;
                        if (typeof bal === "string") {
                            sumCexDrops += Number(bal);
                            queriedAnyCex = true;
                        }
                    } catch (_) { }
                });
                if (queriedAnyCex && sumCexDrops > 0) {
                    cexTrackedXrp = Number(xrpl.dropsToXrp(String(Math.round(sumCexDrops))));
                    ledgerOk = true;
                }
            } catch (_) { }
        }

        // 4. Volume Global 24h (CEX + DEX) com timeout curto de 2.5s
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 2500);
        try {
            const res = await fetch("https://api.coingecko.com/api/v3/simple/price?ids=ripple&vs_currencies=usd&include_24hr_vol=true", {
                signal: controller.signal
            });
            if (res.ok) {
                const data = await res.json();
                const vol24 = Number(data?.ripple?.usd_24h_vol);
                if (Number.isFinite(vol24) && vol24 > 0) {
                    globalVolUsd = vol24;
                }
            }
        } catch (_) {
        } finally {
            clearTimeout(timer);
        }

        const genesisXrp = Number(config.XRP_TOTAL_GENESIS || 100000000000);
        const effectiveEscrow = Number.isFinite(escrowLockedXrp) ? escrowLockedXrp : 38000000000;
        const circulatingXrp = Math.max(0, genesisXrp - effectiveEscrow);
        const effectiveCex = Number.isFinite(cexTrackedXrp) ? cexTrackedXrp : 0;
        const holdEstimated = Math.max(0, circulatingXrp - effectiveCex);

        const cexSharePct = circulatingXrp > 0 && effectiveCex > 0
            ? Number(((effectiveCex / circulatingXrp) * 100).toFixed(2))
            : null;
        const holdSharePct = cexSharePct !== null
            ? Number((100 - cexSharePct).toFixed(2))
            : null;

        const cutoff24hDex = now - WINDOW_24H_MS;
        let dexVol24 = 0;
        if (Array.isArray(global.__xrplDex24hWindow)) {
            global.__xrplDex24hWindow = global.__xrplDex24hWindow.filter(item => item && item.ts >= cutoff24hDex);
            dexVol24 = global.__xrplDex24hWindow.reduce((acc, item) => acc + Number(item.volumeRLUSD || 0), 0);
        }
        const dexGlobalSharePct = (globalVolUsd && globalVolUsd > 0 && dexVol24 > 0)
            ? Number(((dexVol24 / globalVolUsd) * 100).toFixed(4))
            : null;

        macroOnChainState = {
            updatedAtMs: now,
            rlusdCirculatingSupply: rlusdSupply,
            xrpTotalGenesis: genesisXrp,
            xrpEscrowLocked: escrowLockedXrp,
            xrpCirculatingEstimated: circulatingXrp,
            xrpCexReservesTracked: cexTrackedXrp,
            xrpSelfCustodyHoldEstimated: holdEstimated,
            cexSharePct,
            holdSharePct,
            globalVolume24hUsd: globalVolUsd,
            dexVolume24hRlusd: dexVol24,
            dexGlobalSharePct,
            sourceStatus: ledgerOk ? "XRPL_LEDGER_SYNCED" : "FALLBACK_CACHE"
        };
    } finally {
        isMacroWorkerRunning = false;
    }
    return macroOnChainState;
}

const CANDLE_5M_BUCKET_MS = 5 * 60 * 1000;

let exhaustionStreak = { side: null, count: 0 };

function avaliarRadarExaustaoCorredor({
    midPrice,
    microprice,
    obiTop5,
    obiDecay,
    cvd60s,
    cvdSlope = 0,
    vpinProxy60s = 0,
    priceDelta60s,
    upVelocityDecaying = false,
    downVelocityDecaying = false,
    signalAbsorptionDivergence,
    ledgerFlow,
    slippageVenda,
    liquidityWalls = { bidWall: null, askWall: null },
    externalConfluence = { status: 'NO_REF', diffPercent: 0 },
    macroContext = null,
    candleContext,
    timestampMs = Date.now()
}) {
    syncUtcCycle(new Date(timestampMs));

    const srVol = candleContext?.srVol || {
        atr5mPct: 0.25,
        volatilityRegime: "NORMAL",
        confirmMultiplier: 1.0,
        nearestLevel: null,
        nearResistance: false,
        nearSupport: false
    };
    const minLegPct = Number(runtimeConfig.minSwingLegPct || 0.90);
    const baseConfirmPct = Number(runtimeConfig.reversalConfirmPct || 0.35);
    const confirmPct = Number((baseConfirmPct * (srVol.confirmMultiplier || 1.0)).toFixed(4));
    const minCandles5m = Number(runtimeConfig.minCandles5mBetweenPivots || 2);
    const ofiBuyMinPct = runtimeConfig.ofiThreshold > 1
        ? runtimeConfig.ofiThreshold
        : runtimeConfig.ofiThreshold * 100;

    if (pivotState.candidateHigh === null || pivotState.candidateLow === null) {
        pivotState.candidateHigh = midPrice;
        pivotState.candidateLow = midPrice;
        if (pivotState.lastPivotPrice === null) {
            pivotState.lastPivotPrice = midPrice;
        }
    }

    const c1 = candleContext?.c1m || null;
    const c5 = candleContext?.c5m || null;
    const h5 = candleContext?.history?.m5 || null;
    const current5mStartMs = c5?.startMs || (Math.floor(timestampMs / CANDLE_5M_BUCKET_MS) * CANDLE_5M_BUCKET_MS);
    const candles5mElapsed = pivotState.lastPivotCandle5mStartMs !== null
        ? Math.floor((current5mStartMs - pivotState.lastPivotCandle5mStartMs) / CANDLE_5M_BUCKET_MS)
        : minCandles5m;
    const hasMinCandleSpacing = candles5mElapsed >= minCandles5m;

    const breakoutBufferPct = 0.03;
    let extendingLeg = null;
    let continuationTrigger = null;

    const canEvaluateBreakout = pivotState.lastPivotCandle5mStartMs === null ||
        current5mStartMs > pivotState.lastPivotCandle5mStartMs;

    if (canEvaluateBreakout && pivotState.seeking === "BOTTOM" && pivotState.lastPivotPrice && pivotState.lastPivotPrice > 0) {
        const brokenTopLine = pivotState.lastPivotPrice;
        const brokeAboveTop = midPrice > brokenTopLine * (1 + breakoutBufferPct / 100);
        if (brokeAboveTop) {
            const prevBottomSwing = dailySwings.find(s => s.kind === "FUNDO");
            const reanchoredBottom = (prevBottomSwing && Number(prevBottomSwing.price) > 0)
                ? Number(prevBottomSwing.price)
                : Math.min(pivotState.candidateLow || midPrice, midPrice);
            pivotState.lastPivotKind = "FUNDO";
            pivotState.lastPivotPrice = reanchoredBottom;
            pivotState.lastPivotCandle5mStartMs = current5mStartMs;
            pivotState.candidateHigh = Math.max(pivotState.candidateHigh || midPrice, midPrice);
            pivotState.seeking = "TOP";
            extendingLeg = "TOP";
            continuationTrigger = {
                active: true,
                side: "TOP",
                brokenLinePrice: brokenTopLine,
                reanchoredOriginPrice: reanchoredBottom,
                reason: `Rompimento da última resistência registrada ($${brokenTopLine.toFixed(5)}) — alta em extensão`
            };
        }
    } else if (canEvaluateBreakout && pivotState.seeking === "TOP" && pivotState.lastPivotPrice && pivotState.lastPivotPrice > 0) {
        const brokenBottomLine = pivotState.lastPivotPrice;
        const brokeBelowBottom = midPrice < brokenBottomLine * (1 - breakoutBufferPct / 100);
        if (brokeBelowBottom) {
            const prevTopSwing = dailySwings.find(s => s.kind === "TOPO");
            const reanchoredTop = (prevTopSwing && Number(prevTopSwing.price) > 0)
                ? Number(prevTopSwing.price)
                : Math.max(pivotState.candidateHigh || midPrice, midPrice);
            pivotState.lastPivotKind = "TOPO";
            pivotState.lastPivotPrice = reanchoredTop;
            pivotState.lastPivotCandle5mStartMs = current5mStartMs;
            pivotState.candidateLow = Math.min(pivotState.candidateLow || midPrice, midPrice);
            pivotState.seeking = "BOTTOM";
            extendingLeg = "BOTTOM";
            continuationTrigger = {
                active: true,
                side: "BOTTOM",
                brokenLinePrice: brokenBottomLine,
                reanchoredOriginPrice: reanchoredTop,
                reason: `Rompimento do último suporte registrado ($${brokenBottomLine.toFixed(5)}) — queda em extensão`
            };
        }
    }

    if (midPrice > pivotState.candidateHigh) {
        pivotState.candidateHigh = midPrice;
    }
    if (midPrice < pivotState.candidateLow) {
        pivotState.candidateLow = midPrice;
    }

    const isInitialAny = pivotState.seeking === "ANY";
    const corridorSpanPct = pivotState.candidateLow > 0
        ? ((pivotState.candidateHigh - pivotState.candidateLow) / pivotState.candidateLow) * 100
        : 0;

    const effectiveBottomAnchor = isInitialAny
        ? pivotState.candidateLow
        : (pivotState.lastPivotPrice || pivotState.candidateLow || midPrice);
    const effectiveTopAnchor = isInitialAny
        ? pivotState.candidateHigh
        : (pivotState.lastPivotPrice || pivotState.candidateHigh || midPrice);

    const baseRefPrice = isInitialAny
        ? (Math.abs(midPrice - pivotState.candidateLow) >= Math.abs(pivotState.candidateHigh - midPrice)
            ? pivotState.candidateLow
            : pivotState.candidateHigh)
        : (pivotState.lastPivotPrice || midPrice);
    const moveFromLastPivotPct = baseRefPrice > 0 ? ((midPrice - baseRefPrice) / baseRefPrice) * 100 : 0;

    const candidateGainFromBottomPct = effectiveBottomAnchor > 0
        ? ((pivotState.candidateHigh - effectiveBottomAnchor) / effectiveBottomAnchor) * 100
        : 0;
    const candidateDropFromTopPct = effectiveTopAnchor > 0
        ? ((pivotState.candidateLow - effectiveTopAnchor) / effectiveTopAnchor) * 100
        : 0;

    const pullbackFromHighPct = pivotState.candidateHigh > 0
        ? ((midPrice - pivotState.candidateHigh) / pivotState.candidateHigh) * 100
        : 0;
    const bounceFromLowPct = pivotState.candidateLow > 0
        ? ((midPrice - pivotState.candidateLow) / pivotState.candidateLow) * 100
        : 0;

    const top5Buy = obiTop5 ? obiTop5.buyPercent : 50;
    const decayBuy = obiDecay ? obiDecay.buyPercent : 50;
    const cancelRatio = ledgerFlow ? (ledgerFlow.offerCancelRatio || 0) : 0;

    const canEvaluateTop = pivotState.seeking !== "BOTTOM" &&
        hasMinCandleSpacing &&
        candidateGainFromBottomPct >= minLegPct &&
        pullbackFromHighPct <= -confirmPct;

    const sellExhaustionChecks = [
        canEvaluateTop,
        microprice < midPrice || (c1 && c1.isBearish),
        top5Buy < (100 - Math.min(ofiBuyMinPct, 60)) || decayBuy < 48,
        signalAbsorptionDivergence === "BEARISH_DIVERGENCE" ||
        signalAbsorptionDivergence === "BEARISH_ABSORPTION" ||
        cvd60s < -150 ||
        priceDelta60s < 0,
        (c1 && c1.positionInRangePct <= 45) ||
        (h5 && h5.historyPositionPct >= 75) ||
        (c5 && c5.isBearish) ||
        Boolean(srVol.nearResistance),
        cancelRatio > 35 ||
        (slippageVenda && !slippageVenda.semLiquidezSuficiente && slippageVenda.slippagePercent > 0.25)
    ];

    const canEvaluateBottom = pivotState.seeking !== "TOP" &&
        hasMinCandleSpacing &&
        candidateDropFromTopPct <= -minLegPct &&
        bounceFromLowPct >= confirmPct;

    const candleBias = candleContext?.candleBias || "NEUTRAL";
    const sellContextBonus = candleBias === "TOP_EXHAUSTION_CONTEXT" ? 1 : 0;
    const buyContextBonus = candleBias === "BOTTOM_EXHAUSTION_CONTEXT" ? 1 : 0;

    const buyExhaustionChecks = [
        canEvaluateBottom,
        microprice > midPrice || (c1 && c1.isBullish),
        top5Buy > Math.max(ofiBuyMinPct, 55) || decayBuy > 52,
        signalAbsorptionDivergence === "BULLISH_DIVERGENCE" ||
        signalAbsorptionDivergence === "BULLISH_ABSORPTION" ||
        cvd60s > 150 ||
        priceDelta60s > 0,
        (c1 && c1.positionInRangePct >= 55) ||
        (h5 && h5.historyPositionPct <= 25) ||
        (c5 && c5.isBullish) ||
        Boolean(srVol.nearSupport),
        cancelRatio > 35 || (ledgerFlow && (ledgerFlow.ammTxCount || 0) > 0)
    ];
    const sellScore = canEvaluateTop
        ? Math.min(sellExhaustionChecks.filter(Boolean).length + sellContextBonus, 6)
        : 0;
    const buyScore = canEvaluateBottom
        ? Math.min(buyExhaustionChecks.filter(Boolean).length + buyContextBonus, 6)
        : 0;

    let rawCandidate = "NEUTRAL";
    let score = 0;

    if (sellScore >= 4 && sellScore > buyScore) {
        rawCandidate = "SELL_REVERSAL_EXHAUSTION";
        score = sellScore;
    } else if (buyScore >= 4 && buyScore > sellScore) {
        rawCandidate = "BUY_REVERSAL_EXHAUSTION";
        score = buyScore;
    }
    const emaBiasAllows = !runtimeConfig.emaTrendFilter ||
        (rawCandidate === "SELL_REVERSAL_EXHAUSTION" && candleBias === "TOP_EXHAUSTION_CONTEXT") ||
        (rawCandidate === "BUY_REVERSAL_EXHAUSTION" && candleBias === "BOTTOM_EXHAUSTION_CONTEXT");

    if (rawCandidate !== "NEUTRAL" && !emaBiasAllows) {
        rawCandidate = "NEUTRAL";
        score = 0;
    }

    if (rawCandidate === "NEUTRAL") {
        exhaustionStreak = { side: null, count: 0 };
    } else if (exhaustionStreak.side === rawCandidate) {
        exhaustionStreak.count += 1;
    } else {
        exhaustionStreak = { side: rawCandidate, count: 1 };
    }

    const confirmed = rawCandidate !== "NEUTRAL" && exhaustionStreak.count >= 2;
    let recordedSwing = null;

    const latestSwing = dailySwings[0] || null;
    const isSameOrDuplicate = (kind, priceVal, legPctVal) => {
        if (!latestSwing) return { skip: false, replaceIndex: -1 };
        const priceDiffPct = latestSwing.price > 0
            ? Math.abs((priceVal - latestSwing.price) / latestSwing.price) * 100
            : 0;
        const legDiffPct = Math.abs(Number(legPctVal) - Number(latestSwing.legMovePct));
        const isDup = priceDiffPct < 0.08 && legDiffPct < 0.05;

        if (latestSwing.kind === kind) {
            if (isDup) return { skip: true, replaceIndex: -1 };
            const secondSwing = dailySwings[1] || null;
            if (!secondSwing || secondSwing.kind !== kind) {
                return { skip: false, replaceIndex: 0 };
            }
            return { skip: true, replaceIndex: -1 };
        }
        if (isDup) return { skip: true, replaceIndex: -1 };
        return { skip: false, replaceIndex: -1 };
    };

    if (confirmed && rawCandidate === "SELL_REVERSAL_EXHAUSTION") {
        const topPrice = pivotState.candidateHigh;
        const legGainPct = pivotState.lastPivotKind === "FUNDO" && pivotState.lastPivotPrice > 0
            ? ((topPrice - pivotState.lastPivotPrice) / pivotState.lastPivotPrice) * 100
            : candidateGainFromBottomPct;

        const decision = isSameOrDuplicate("TOPO", topPrice, legGainPct);
        if (!decision.skip) {
            const swingDate = new Date(timestampMs);
            recordedSwing = {
                ts: timestampMs,
                utcDayKey: getUtcDayKey(swingDate),
                timeLabel: formatUtcAndBrtTime(swingDate),
                kind: "TOPO",
                price: Number(topPrice),
                score,
                maxScore: 6,
                legMovePct: Number(legGainPct)
            };
            if (decision.replaceIndex === 0) {
                dailySwings[0] = recordedSwing;
            } else {
                dailySwings.unshift(recordedSwing);
                if (dailySwings.length > 50) dailySwings.pop();
            }
            salvarEstadoSwingsJSON();
            enviarAlertaTelegramSeAtivo(recordedSwing);
        }

        pivotState.lastPivotKind = "TOPO";
        pivotState.lastPivotPrice = topPrice;
        pivotState.lastPivotCandle5mStartMs = current5mStartMs;
        pivotState.candidateLow = midPrice;
        pivotState.candidateHigh = midPrice;
        pivotState.seeking = "BOTTOM";
        exhaustionStreak = { side: null, count: 0 };
    } else if (confirmed && rawCandidate === "BUY_REVERSAL_EXHAUSTION") {
        const bottomPrice = pivotState.candidateLow;
        const legDropPct = pivotState.lastPivotKind === "TOPO" && pivotState.lastPivotPrice > 0
            ? ((bottomPrice - pivotState.lastPivotPrice) / pivotState.lastPivotPrice) * 100
            : candidateDropFromTopPct;

        const decision = isSameOrDuplicate("FUNDO", bottomPrice, legDropPct);
        if (!decision.skip) {
            const swingDate = new Date(timestampMs);
            recordedSwing = {
                ts: timestampMs,
                utcDayKey: getUtcDayKey(swingDate),
                timeLabel: formatUtcAndBrtTime(swingDate),
                kind: "FUNDO",
                price: Number(bottomPrice),
                score,
                maxScore: 6,
                legMovePct: Number(legDropPct)
            };
            if (decision.replaceIndex === 0) {
                dailySwings[0] = recordedSwing;
            } else {
                dailySwings.unshift(recordedSwing);
                if (dailySwings.length > 50) dailySwings.pop();
            }
            salvarEstadoSwingsJSON();
            enviarAlertaTelegramSeAtivo(recordedSwing);
        }

        pivotState.lastPivotKind = "FUNDO";
        pivotState.lastPivotPrice = bottomPrice;
        pivotState.lastPivotCandle5mStartMs = current5mStartMs;
        pivotState.candidateHigh = midPrice;
        pivotState.candidateLow = midPrice;
        pivotState.seeking = "TOP";
        exhaustionStreak = { side: null, count: 0 };
    }

    const activeLegMovePct = pivotState.lastPivotPrice && pivotState.lastPivotPrice > 0
        ? ((midPrice - pivotState.lastPivotPrice) / pivotState.lastPivotPrice) * 100
        : 0;
    pivotState.legMovePct = activeLegMovePct;

    let phaseLabel = "EM_OBSERVACAO";
    if (pivotState.seeking === "TOP") {
        phaseLabel = candidateGainFromBottomPct >= minLegPct
            ? "ALVO_ALTA_ATINGIDO_AGUARDANDO_TOPO"
            : `SUBINDO_DESDE_FUNDO (${candidateGainFromBottomPct.toFixed(2)}% / ${minLegPct.toFixed(2)}%)`;
    } else if (pivotState.seeking === "BOTTOM") {
        phaseLabel = Math.abs(candidateDropFromTopPct) >= minLegPct
            ? "ALVO_QUEDA_ATINGIDO_AGUARDANDO_FUNDO"
            : `CAINDO_DESDE_TOPO (${candidateDropFromTopPct.toFixed(2)}% / -${minLegPct.toFixed(2)}%)`;
    } else {
        phaseLabel = "MAPEANDO_PRIMEIRO_PIVOT";
    }
    pivotState.phaseLabel = phaseLabel;

    const h15 = candleContext?.history?.m15 || null;
    const h1 = candleContext?.history?.h1 || null;
    const cancelSpike = Boolean(ledgerFlow && ledgerFlow.cancelSpike);
    const nearAskWall = Boolean(liquidityWalls?.askWall?.isNear);
    const nearBidWall = Boolean(liquidityWalls?.bidWall?.isNear);

    // Trava direcional: avalia exaustao de TOPO em perna de alta e de FUNDO em perna de queda (inclusive durante ANY)
    const minPreLegPct = Math.max(0.20, minLegPct * 0.45);
    const corridorMidPrice = (pivotState.candidateHigh + pivotState.candidateLow) / 2;
    const allowTopPreExhaustion = pivotState.seeking !== "BOTTOM" &&
        (pivotState.seeking === "TOP"
            ? candidateGainFromBottomPct >= minPreLegPct
            : (candidateGainFromBottomPct >= minPreLegPct && midPrice >= corridorMidPrice));
    const allowBottomPreExhaustion = pivotState.seeking !== "TOP" &&
        (pivotState.seeking === "BOTTOM"
            ? Math.abs(candidateDropFromTopPct) >= minPreLegPct
            : (Math.abs(candidateDropFromTopPct) >= minPreLegPct && midPrice <= corridorMidPrice));

    const minStaircaseCandles = Math.max(2, (minCandles5m || 3) - 1);
    const hasStaircaseMaturity = candles5mElapsed >= minStaircaseCandles;

    let topPrePts = 0;
    if (allowTopPreExhaustion) {
        if (upVelocityDecaying) topPrePts += 18;
        if (signalAbsorptionDivergence === "BEARISH_ABSORPTION" || signalAbsorptionDivergence === "BEARISH_DIVERGENCE") topPrePts += 22;
        if (cvd60s < -200 || cvdSlope < -250) topPrePts += 14;
        if (top5Buy < 42 || microprice < midPrice) topPrePts += 12;
        if (Boolean(srVol.nearResistance) || nearAskWall) topPrePts += 15;
        if ((h5 && h5.historyPositionPct >= 75) || (h15 && h15.historyPositionPct >= 80) || (h1 && h1.historyPositionPct >= 85)) topPrePts += 9;
        if (hasStaircaseMaturity && (candleBias === "TOP_EXHAUSTION_CONTEXT" || (c1 && (c1.isBearish || c1.positionInRangePct <= 45)) || (c5 && c5.isBearish))) topPrePts += 12;
        if (externalConfluence?.status === "LOCAL_PREMIUM" || cancelSpike) topPrePts += 6;
        if (vpinProxy60s >= 65 && cvd60s < 0) topPrePts += 6;
        if (macroContext) {
            if (Number(macroContext.cexNetflowXrp1h || 0) >= 50000) topPrePts += 8;
            if (Number(macroContext.rlusdBurn24h || 0) > 0 || Number(macroContext.escrowReleased24h || 0) > 0) topPrePts += 5;
        }
    }

    let bottomPrePts = 0;
    if (allowBottomPreExhaustion) {
        if (downVelocityDecaying) bottomPrePts += 18;
        if (signalAbsorptionDivergence === "BULLISH_ABSORPTION" || signalAbsorptionDivergence === "BULLISH_DIVERGENCE") bottomPrePts += 22;
        if (cvd60s > 200 || cvdSlope > 250) bottomPrePts += 14;
        if (top5Buy > 58 || microprice > midPrice) bottomPrePts += 12;
        if (Boolean(srVol.nearSupport) || nearBidWall) bottomPrePts += 15;
        if ((h5 && h5.historyPositionPct <= 25) || (h15 && h15.historyPositionPct <= 20) || (h1 && h1.historyPositionPct <= 15)) bottomPrePts += 9;
        if (hasStaircaseMaturity && (candleBias === "BOTTOM_EXHAUSTION_CONTEXT" || (c1 && (c1.isBullish || c1.positionInRangePct >= 55)) || (c5 && c5.isBullish))) bottomPrePts += 12;
        if (externalConfluence?.status === "LOCAL_DISCOUNT" || cancelSpike) bottomPrePts += 6;
        if (vpinProxy60s >= 65 && cvd60s > 0) bottomPrePts += 6;
        if (macroContext) {
            if (Number(macroContext.cexNetflowXrp1h || 0) <= -50000) bottomPrePts += 8;
            if (Number(macroContext.rlusdMint24h || 0) > 0 || Number(macroContext.cexInflowRlusd1h || 0) >= 25000) bottomPrePts += 5;
        }
    }

    const topPreExhaustionPct = Math.min(100, Math.round(topPrePts));
    const bottomPreExhaustionPct = Math.min(100, Math.round(bottomPrePts));
    const preExhaustionPct = Math.max(topPreExhaustionPct, bottomPreExhaustionPct);
    const preExhaustionSide = preExhaustionPct === 0 || topPreExhaustionPct === bottomPreExhaustionPct
        ? (pivotState.seeking === "TOP" ? "TOP" : (pivotState.seeking === "BOTTOM" ? "BOTTOM" : (midPrice >= corridorMidPrice ? "TOP" : "BOTTOM")))
        : (topPreExhaustionPct > bottomPreExhaustionPct ? "TOP" : "BOTTOM");

    const topTriggerPrice = Number((pivotState.candidateHigh * (1 - confirmPct / 100)).toFixed(5));
    const bottomTriggerPrice = Number((pivotState.candidateLow * (1 + confirmPct / 100)).toFixed(5));
    const activeTrailingStopPrice = pivotState.seeking === "TOP"
        ? topTriggerPrice
        : (pivotState.seeking === "BOTTOM"
            ? bottomTriggerPrice
            : (preExhaustionSide === "TOP" ? topTriggerPrice : bottomTriggerPrice));

    // Régua Unidirecional Resetável por Perna (0% = Origem -> 100% = Exaustão/Reversão da Ponta Ativa)
    const rulerDirection = pivotState.seeking === "BOTTOM"
        ? "DOWN"
        : (pivotState.seeking === "TOP" ? "UP" : (midPrice >= corridorMidPrice ? "UP" : "DOWN"));
    const rulerOriginPrice = rulerDirection === "UP" ? effectiveBottomAnchor : effectiveTopAnchor;
    const rulerTargetPrice = rulerDirection === "UP"
        ? Math.max(pivotState.candidateHigh, rulerOriginPrice * (1 + minLegPct / 100))
        : Math.min(pivotState.candidateLow, rulerOriginPrice * (1 - minLegPct / 100));
    const rulerSpan = Math.abs(rulerTargetPrice - rulerOriginPrice);
    const rawRulerTravelPct = rulerSpan > 0
        ? (rulerDirection === "UP"
            ? ((midPrice - rulerOriginPrice) / rulerSpan) * 100
            : ((rulerOriginPrice - midPrice) / rulerSpan) * 100)
        : 0;
    const clampedTravelPct = Math.max(0, Math.min(100, rawRulerTravelPct));
    const rulerProgressPct = confirmed
        ? 100
        : Math.max(0, Math.min(100, Math.round(Math.max(clampedTravelPct, preExhaustionPct * 0.92))));

    let rulerStage = "IGNICAO_PERNA";
    if (rulerProgressPct < 15) rulerStage = "ORIGEM_PIVO";
    else if (rulerProgressPct < 35) rulerStage = "IGNICAO_PERNA";
    else if (rulerProgressPct < 65) rulerStage = "CRUZAMENTO_MEDIAS";
    else if (rulerProgressPct < 85) rulerStage = "IMPULSO_PRE_EXAUSTAO";
    else rulerStage = "ZONA_EXAUSTAO_REVERSAO";

    const projectPriceOnRuler = (p) => {
        if (!Number.isFinite(Number(p)) || Number(p) <= 0 || rulerSpan <= 0) return null;
        const pct = rulerDirection === "UP"
            ? ((Number(p) - rulerOriginPrice) / rulerSpan) * 100
            : ((rulerOriginPrice - Number(p)) / rulerSpan) * 100;
        return Math.max(0, Math.min(100, Math.round(pct)));
    };

    const nearestSrLabel = srVol.nearestLevel?.label || "S/R";
    const nearestSrPrice = (nearestSrLabel === "VWAP" && vwapAtual > 0) ? null : (srVol.nearestLevel?.price || null);

    const rulerMarkers = [
        { key: "VWAP", label: "VWAP", price: vwapAtual > 0 ? vwapAtual : null, pct: projectPriceOnRuler(vwapAtual), color: "#bc8cff" },
        { key: "GATILHO", label: "Gatilho", price: activeTrailingStopPrice, pct: projectPriceOnRuler(activeTrailingStopPrice), color: "#ff9f1c" },
        { key: "SR", label: nearestSrLabel, price: nearestSrPrice, pct: projectPriceOnRuler(nearestSrPrice), color: "#ffd166" },
        { key: "BID_WALL", label: "BidWall", price: liquidityWalls?.bidWall?.price || null, pct: projectPriceOnRuler(liquidityWalls?.bidWall?.price), color: "#ff4d6d" },
        { key: "ASK_WALL", label: "AskWall", price: liquidityWalls?.askWall?.price || null, pct: projectPriceOnRuler(liquidityWalls?.askWall?.price), color: "#00e676" }
    ].filter(m => m.price !== null && m.pct !== null);

    const isMarkerCrossed = (m) => rulerDirection === "UP"
        ? midPrice >= Number(m.price)
        : midPrice <= Number(m.price);

    const crossedMarkers = rulerMarkers.filter(isMarkerCrossed).map(m => m.label);
    const aheadMarkers = rulerMarkers.filter(m => !isMarkerCrossed(m)).map(m => m.label);

    let earlyWarningState = "TREND_ACTIVE";
    let plainExplanation = rulerDirection === "UP"
        ? `Perna de alta na etapa ${rulerStage} (${rulerProgressPct}% da trilha) — comprando força.`
        : `Perna de queda na etapa ${rulerStage} (${rulerProgressPct}% da trilha) — pressão vendedora ativa.`;

    if (continuationTrigger?.active) {
        earlyWarningState = "TREND_CONTINUATION_BREAKOUT";
        plainExplanation = continuationTrigger.reason;
    } else if (confirmed && rawCandidate === "SELL_REVERSAL_EXHAUSTION") {
        earlyWarningState = "CONFIRMED_TOP_REVERSAL";
        plainExplanation = "Topo de exaustao confirmado: pressao compradora esgotou e fluxo virou para venda.";
        pivotState.lastWatchSide = "TOP";
        pivotState.lastWatchAtMs = timestampMs;
    } else if (confirmed && rawCandidate === "BUY_REVERSAL_EXHAUSTION") {
        earlyWarningState = "CONFIRMED_BOTTOM_REVERSAL";
        plainExplanation = "Fundo de exaustao confirmado: pressao vendedora esgotou e fluxo virou para compra.";
        pivotState.lastWatchSide = "BOTTOM";
        pivotState.lastWatchAtMs = timestampMs;
    } else if (allowTopPreExhaustion && topPreExhaustionPct >= 55 && topPreExhaustionPct > bottomPreExhaustionPct) {
        earlyWarningState = "WATCH_TOP_REVERSAL";
        plainExplanation = "Atencao: alta perdendo velocidade perto de resistencia/parede de venda. Evite comprar no topo.";
        pivotState.lastWatchSide = "TOP";
        pivotState.lastWatchAtMs = timestampMs;
    } else if (allowBottomPreExhaustion && bottomPreExhaustionPct >= 55 && bottomPreExhaustionPct > topPreExhaustionPct) {
        earlyWarningState = "WATCH_BOTTOM_REVERSAL";
        plainExplanation = "Atencao: queda perdendo velocidade perto de suporte/parede de compra. Possivel repique de fundo.";
        pivotState.lastWatchSide = "BOTTOM";
        pivotState.lastWatchAtMs = timestampMs;
    }

    return {
        legAnchorPrice: pivotState.lastPivotPrice,
        legAnchorSide: pivotState.lastPivotKind,
        legMovePct: activeLegMovePct,
        moveFromLastPivotPct,
        corridorSpanPct,
        trailingHigh: pivotState.candidateHigh,
        trailingLow: pivotState.candidateLow,
        pullbackFromHighPct,
        bounceFromLowPct,
        seekingPivot: pivotState.seeking,
        lastPivotKind: pivotState.lastPivotKind,
        extendingLeg,
        continuationTrigger,
        effectiveConfirmPct: confirmPct,
        topTriggerPrice,
        bottomTriggerPrice,
        trailingStopPrice: activeTrailingStopPrice,
        phaseLabel: extendingLeg
            ? `ESTENDENDO_${extendingLeg}_LEG (${phaseLabel})`
            : phaseLabel,
        candles5mElapsed,
        minCandles5mRequired: minCandles5m,
        trajectoryRuler: {
            direction: rulerDirection,
            progressPct: rulerProgressPct,
            stage: rulerStage,
            originPrice: rulerOriginPrice,
            targetPrice: rulerTargetPrice,
            markers: rulerMarkers,
            crossedLabels: crossedMarkers,
            aheadLabels: aheadMarkers
        },
        signal: rawCandidate,
        confirmed,
        confirmations: exhaustionStreak.count,
        score,
        maxScore: 6,
        preExhaustionPct,
        topPreExhaustionPct,
        bottomPreExhaustionPct,
        preExhaustionSide,
        earlyWarningState,
        plainExplanation,
        recordedSwing,
        dailySwings,
        utcDayKey: currentUtcDayKey,
        runtimeConfig
    };
}

function syncDayRange(price, timestampMs = Date.now()) {
    const dayKey = getUtcDayKey(new Date(timestampMs));
    if (dayRangeState.high === null || dayRangeState.low === null) {
        dayRangeState = {
            dayKey,
            high: price,
            low: price,
            open: price
        };
        return dayRangeState;
    }
    dayRangeState.dayKey = dayKey;
    if (price > dayRangeState.high) dayRangeState.high = price;
    if (price < dayRangeState.low) dayRangeState.low = price;
    return dayRangeState;
}

function atualizarCandlesAgregados(price, timestampMs = Date.now()) {
    if (!Number.isFinite(price) || price <= 0) {
        return { candle1m: null, candle5m: null, candle15m: null, candle1h: null, dayRange: null };
    }

    const upsertCandle = (arr, bucketMs, maxLen) => {
        const bucketStart = Math.floor(timestampMs / bucketMs) * bucketMs;
        const last = arr[arr.length - 1];

        if (!last || last.startMs !== bucketStart) {
            const novo = {
                startMs: bucketStart,
                open: price,
                high: price,
                low: price,
                close: price,
                ticks: 1
            };
            arr.push(novo);
            if (arr.length > maxLen) {
                arr.shift();
            }
            return novo;
        }

        last.high = Math.max(last.high, price);
        last.low = Math.min(last.low, price);
        last.close = price;
        last.ticks += 1;
        return last;
    };

    const c1m = upsertCandle(candles1m, CANDLE_1M_MS, MAX_CANDLES_1M_STORED);
    const c5m = upsertCandle(candles5m, CANDLE_5M_MS, MAX_CANDLES_5M_STORED);
    const c15m = upsertCandle(candles15m, CANDLE_15M_MS, MAX_CANDLES_15M_STORED);
    const c1h = upsertCandle(candles1h, CANDLE_1H_MS, MAX_CANDLES_1H_STORED);
    const dayRange = syncDayRange(price, timestampMs);

    return { candle1m: c1m, candle5m: c5m, candle15m: c15m, candle1h: c1h, dayRange };
}

function calcularVolatilidadeESuporteResistencia(currentPrice, s5, s15, vwapVal) {
    const closed5m = candles5m.slice(0, -1).slice(-12);
    let atrSumPct = 0;
    let atrCount = 0;
    for (const c of closed5m) {
        if (c && c.low > 0 && c.high >= c.low) {
            atrSumPct += ((c.high - c.low) / c.low) * 100;
            atrCount += 1;
        }
    }
    const atr5mPct = atrCount > 0 ? atrSumPct / atrCount : 0.25;

    let volatilityRegime = "NORMAL";
    let confirmMultiplier = 1.0;
    if (atr5mPct < 0.16) {
        volatilityRegime = "CALMO";
        confirmMultiplier = 0.85;
    } else if (atr5mPct > 0.45) {
        volatilityRegime = "TENSO";
        confirmMultiplier = 1.35;
    }

    const levels = [];
    if (s5 && Number.isFinite(s5.historyHigh)) levels.push({ label: "5m_HIGH", price: s5.historyHigh, weight: 1 });
    if (s5 && Number.isFinite(s5.historyLow)) levels.push({ label: "5m_LOW", price: s5.historyLow, weight: 1 });
    if (s15 && Number.isFinite(s15.historyHigh)) levels.push({ label: "15m_HIGH", price: s15.historyHigh, weight: 1.2 });
    if (s15 && Number.isFinite(s15.historyLow)) levels.push({ label: "15m_LOW", price: s15.historyLow, weight: 1.2 });

    const closed1h = candles1h.slice(0, -1).slice(-12);
    if (closed1h.length > 0) {
        const h1High = Math.max(...closed1h.map(c => c.high));
        const h1Low = Math.min(...closed1h.map(c => c.low));
        if (Number.isFinite(h1High)) levels.push({ label: "1H_RES", price: h1High, weight: 1.6 });
        if (Number.isFinite(h1Low)) levels.push({ label: "1H_SUP", price: h1Low, weight: 1.6 });
    }

    if (dayRangeState && Number.isFinite(dayRangeState.high)) {
        levels.push({ label: "D_RES_24H", price: dayRangeState.high, weight: 2.0 });
    }
    if (dayRangeState && Number.isFinite(dayRangeState.low)) {
        levels.push({ label: "D_SUP_24H", price: dayRangeState.low, weight: 2.0 });
    }
    if (Number.isFinite(vwapVal) && vwapVal > 0) {
        levels.push({ label: "VWAP", price: vwapVal, weight: 1.3 });
    }

    let nearestLevel = null;
    let minDistPct = Infinity;
    for (const lvl of levels) {
        if (!lvl.price || lvl.price <= 0 || !currentPrice) continue;
        const distPct = (Math.abs(currentPrice - lvl.price) / currentPrice) * 100;
        if (distPct < minDistPct) {
            minDistPct = distPct;
            nearestLevel = { ...lvl, distPct };
        }
    }

    const nearResistance = nearestLevel &&
        (nearestLevel.label.includes("HIGH") || nearestLevel.label.includes("RES")) &&
        nearestLevel.distPct <= 0.22;

    const nearSupport = nearestLevel &&
        (nearestLevel.label.includes("LOW") || nearestLevel.label.includes("SUP")) &&
        nearestLevel.distPct <= 0.22;

    return {
        atr5mPct,
        volatilityRegime,
        confirmMultiplier,
        nearestLevel,
        nearResistance,
        nearSupport
    };
}

function resumirSerieHistorica(series, currentPrice, lookbackCount = 10) {
    if (!Array.isArray(series) || series.length === 0) {
        return {
            current: null,
            closedCount: 0,
            historyHigh: null,
            historyLow: null,
            historyRangePct: 0,
            historyPositionPct: 50,
            regime: "SIDEWAYS_RANGE"
        };
    }

    const current = series[series.length - 1];
    const closed = series.slice(0, -1).slice(-lookbackCount);
    const referenceCandles = closed.length > 0 ? [...closed, current] : [current];

    let historyHigh = -Infinity;
    let historyLow = Infinity;
    for (const c of referenceCandles) {
        if (c.high > historyHigh) historyHigh = c.high;
        if (c.low < historyLow) historyLow = c.low;
    }

    const rangeSpan = historyHigh - historyLow;
    const historyRangePct = historyLow > 0 ? (rangeSpan / historyLow) * 100 : 0;
    const historyPositionPct = rangeSpan > 0
        ? Math.max(0, Math.min(100, ((currentPrice - historyLow) / rangeSpan) * 100))
        : 50;

    const firstRef = referenceCandles[0];
    const netChangePct = (firstRef && firstRef.open > 0)
        ? ((currentPrice - firstRef.open) / firstRef.open) * 100
        : 0;

    let regime = "SIDEWAYS_RANGE";
    if (historyRangePct <= 0.35 && Math.abs(netChangePct) <= 0.25) {
        regime = "SIDEWAYS_RANGE";
    } else if (netChangePct > 0.25 && historyPositionPct >= 60) {
        regime = "TREND_UP";
    } else if (netChangePct < -0.25 && historyPositionPct <= 40) {
        regime = "TREND_DOWN";
    } else if (historyPositionPct >= 75 || historyPositionPct <= 25) {
        regime = "TRANSITION_EXHAUSTION";
    }

    const calcCandleMetrics = (c) => {
        if (!c || c.high === c.low) {
            return { positionInRangePct: 50, bodyChangePct: 0, isBearish: false, isBullish: false };
        }
        const positionInRangePct = ((currentPrice - c.low) / (c.high - c.low)) * 100;
        const bodyChangePct = c.open > 0 ? ((c.close - c.open) / c.open) * 100 : 0;
        return {
            positionInRangePct,
            bodyChangePct,
            isBearish: c.close < c.open,
            isBullish: c.close > c.open
        };
    };

    return {
        current: current ? { ...current, ...calcCandleMetrics(current) } : null,
        closedCount: closed.length,
        historyHigh,
        historyLow,
        historyRangePct,
        historyPositionPct,
        regime
    };
}

function avaliarContextoCandles(currentPrice, c1m, c5m, c15m) {
    const s1 = resumirSerieHistorica(candles1m, currentPrice, 10);
    const s5 = resumirSerieHistorica(candles5m, currentPrice, 10);
    const s15 = resumirSerieHistorica(candles15m, currentPrice, 10);

    const m1 = s1.current || { positionInRangePct: 50, bodyChangePct: 0, isBearish: false, isBullish: false };

    let candleBias = "NEUTRAL";
    if (
        (s5.historyPositionPct >= 75 || s15.historyPositionPct >= 75) &&
        (m1.isBearish || m1.bodyChangePct < 0)
    ) {
        candleBias = "TOP_EXHAUSTION_CONTEXT";
    } else if (
        (s5.historyPositionPct <= 25 || s15.historyPositionPct <= 25) &&
        (m1.isBullish || m1.bodyChangePct > 0)
    ) {
        candleBias = "BOTTOM_EXHAUSTION_CONTEXT";
    }

    const marketRegime = s5.closedCount >= 2 ? s5.regime : s1.regime;
    const srVol = calcularVolatilidadeESuporteResistencia(currentPrice, s5, s15, vwapAtual);

    const s1h = resumirSerieHistorica(candles1h, currentPrice, 12);

    return {
        c1m: s1.current,
        c5m: s5.current,
        c15m: s15.current,
        c1h: s1h.current,
        history: {
            m1: s1,
            m5: s5,
            m15: s15,
            h1: s1h
        },
        series: {
            m1: candles1m.slice(-30),
            m5: candles5m.slice(-30),
            m15: candles15m.slice(-30),
            h1: candles1h.slice(-24)
        },
        dayRange: dayRangeState,
        srVol,
        marketRegime,
        candleBias
    };
}

let bookRpcGuardState = {
    consecutiveErrors: 0,
    cooldownUntilMs: 0,
    lastErrorLogMs: 0
};

function getAdaptiveBookCadence() {
    const baseInterval = Math.max(Number(runtimeConfig.pollingIntervalMs || 5000), 2500);
    const health = engine.getNodeHealthSummary ? engine.getNodeHealthSummary() : {};
    const rtt = Number(health?.activeRttMs);
    const isHighLatency = Number.isFinite(rtt) && rtt > 700;
    const isDegraded = bookRpcGuardState.consecutiveErrors > 0 || isHighLatency;

    return {
        minIntervalMs: isHighLatency ? Math.max(baseInterval * 2, 10000) : baseInterval,
        bookLimit: 20
    };
}

async function coletarDadosTelemetry(force = false) {
    try {
        if (!engine.client || !engine.client.isConnected()) {
            return null;
        }

        const now = Date.now();
        if (!force && now < bookRpcGuardState.cooldownUntilMs) {
            return null;
        }

        const { minIntervalMs, bookLimit } = getAdaptiveBookCadence();
        if (!force && now - lastTelemetryRunMs < minIntervalMs) {
            return null;
        }
        lastTelemetryRunMs = now;

        const [asksResponse, bidsResponse] = await Promise.all([
            engine.client.request({
                command: "book_offers",
                taker_gets: { currency: config.CURRENCY_XRP },
                taker_pays: { currency: config.CURRENCY_RLUSD, issuer: config.RLUSD_ISSUER },
                limit: bookLimit
            }),
            engine.client.request({
                command: "book_offers",
                taker_gets: { currency: config.CURRENCY_RLUSD, issuer: config.RLUSD_ISSUER },
                taker_pays: { currency: config.CURRENCY_XRP },
                limit: bookLimit
            })
        ]);

        bookRpcGuardState.consecutiveErrors = 0;
        bookRpcGuardState.cooldownUntilMs = 0;

        const asks = asksResponse.result.offers || [];
        const bids = bidsResponse.result.offers || [];

        if (asks.length === 0 || bids.length === 0) return null;

        const bestAsk = parseOffer(asks[0]);
        const bestBid = parseOffer(bids[0]);

        const midPrice = (bestAsk.precoUnitario + bestBid.precoUnitario) / 2;
        const spreadNominal = bestAsk.precoUnitario - bestBid.precoUnitario;
        const spreadPercentual = (spreadNominal / bestAsk.precoUnitario) * 100;

        const totalTop1Vol = bestBid.qttXRP + bestAsk.qttXRP;
        const microprice = totalTop1Vol > 0
            ? ((bestAsk.precoUnitario * bestBid.qttXRP) + (bestBid.precoUnitario * bestAsk.qttXRP)) / totalTop1Vol
            : midPrice;

        let profundidadeAskXRP = 0;
        let profundidadeAskRLUSD = 0;
        asks.slice(0, 10).forEach(offer => {
            const parsed = parseOffer(offer);
            profundidadeAskXRP += parsed.qttXRP;
            profundidadeAskRLUSD += parsed.valorRLUSD;
        });

        let profundidadeBidXRP = 0;
        let profundidadeBidRLUSD = 0;
        bids.slice(0, 10).forEach(offer => {
            const parsed = parseOffer(offer);
            profundidadeBidXRP += parsed.qttXRP;
            profundidadeBidRLUSD += parsed.valorRLUSD;
        });

        const obiTop5 = calcularOBI(bids, asks, 5, 0);
        const obiTop10 = calcularOBI(bids, asks, 10, 0);
        const obiTop20 = calcularOBI(bids, asks, 20, 0);
        const obiDecay = calcularOBI(bids, asks, 20, OBI_DECAY_LAMBDA);
        const trackedWalletEnv = (process.env.TRACKED_WALLET_ADDRESS || process.env.XRPL_WALLET_ADDRESS || "").trim();
        const orderBookVisual = construirLivroVisual(bids, asks, trackedWalletEnv, 20);

        const slipAmount = Math.max(Number(runtimeConfig.slippageAmountRlusd || 1000), 10);
        const simulaCompra = calcularSlippage(asks, slipAmount, bestAsk.precoUnitario, true);
        const simulaVenda = calcularSlippage(bids, slipAmount, bestBid.precoUnitario, false);

        const stabilizedMid = calcularMidEstabilizado(midPrice);
        const liquidityWalls = detectarParedesLiquidez(bids, asks, stabilizedMid);
        const fluxoCvd = avaliarCvdEAbsorcao(stabilizedMid);
        const fluxoLedger = resumirFluxoLedger();

        const { candle1m, candle5m, candle15m, candle1h, dayRange } = atualizarCandlesAgregados(stabilizedMid, now);
        const candleContext = avaliarContextoCandles(stabilizedMid, candle1m, candle5m, candle15m, candle1h, dayRange);
        const externalConfluence = await obterReferenciaExternaXRP(stabilizedMid);
        const macroWhaleSummary = resumirMovimentacoesMacro();

        const exhaustionRadar = avaliarRadarExaustaoCorredor({
            midPrice: stabilizedMid,
            microprice,
            obiTop5,
            obiDecay,
            cvd60s: fluxoCvd.cvd60s,
            cvdSlope: fluxoCvd.cvdSlope,
            vpinProxy60s: fluxoCvd.vpinProxy60s,
            priceDelta60s: fluxoCvd.priceDelta60s,
            upVelocityDecaying: fluxoCvd.upVelocityDecaying,
            downVelocityDecaying: fluxoCvd.downVelocityDecaying,
            signalAbsorptionDivergence: fluxoCvd.signalAbsorptionDivergence,
            ledgerFlow: fluxoLedger,
            slippageVenda: simulaVenda,
            liquidityWalls,
            externalConfluence,
            macroContext: macroWhaleSummary,
            candleContext,
            timestampMs: now
        });

        const macroRadar = avaliarReguaMacroGlobal({
            spotPrice: externalConfluence?.price || stabilizedMid,
            spotHistory: externalSpotHistory,
            dayRange,
            macroSummary: macroWhaleSummary,
            macroOnChain: macroOnChainState,
            externalConfluence,
            timestampMs: now
        });
        const dualScaleConfluence = calcularConfluenciaDualScale(macroRadar, exhaustionRadar);

        const riskSummary = {
            marketRegime: candleContext.marketRegime,
            earlyWarningState: exhaustionRadar.earlyWarningState,
            preExhaustionPct: exhaustionRadar.preExhaustionPct,
            preExhaustionSide: exhaustionRadar.preExhaustionSide,
            pauseNewBuysRecommended: exhaustionRadar.earlyWarningState === "WATCH_TOP_REVERSAL" || exhaustionRadar.earlyWarningState === "CONFIRMED_TOP_REVERSAL",
            favorableBottomEntry: exhaustionRadar.earlyWarningState === "WATCH_BOTTOM_REVERSAL" || exhaustionRadar.earlyWarningState === "CONFIRMED_BOTTOM_REVERSAL",
            macroSignal: macroRadar.signal,
            macroScore: macroRadar.score,
            dualScaleAlignment: dualScaleConfluence.alignment,
            quotaAllocationPct: dualScaleConfluence.quotaAllocationPct,
            headline: exhaustionRadar.plainExplanation
        };

        const timeSec = Math.floor(now / 1000);
        const lastTick = tickHistory[tickHistory.length - 1];
        const safeTimeSec = lastTick && timeSec <= lastTick.timeSec ? lastTick.timeSec + 1 : timeSec;
        tickHistory.push({
            timeSec: safeTimeSec,
            midPrice: stabilizedMid,
            vwap: vwapAtual > 0 ? vwapAtual : null
        });
        if (tickHistory.length > MAX_TICK_HISTORY) {
            tickHistory.shift();
        }

        const snapshotPayload = {
            timestamp: new Date().toLocaleTimeString('pt-BR'),
            timestampMs: now,
            bestAsk: bestAsk.precoUnitario,
            bestBid: bestBid.precoUnitario,
            midPrice: stabilizedMid,
            rawMidPrice: midPrice,
            microprice,
            spreadNominal,
            spreadPercentual,
            profundidadeAskXRP,
            profundidadeAskRLUSD,
            profundidadeBidXRP,
            profundidadeBidRLUSD,
            imbalanceBuyPercent: obiTop10.buyPercent,
            imbalanceSellPercent: obiTop10.sellPercent,
            obiTop5,
            obiTop20,
            obiDecay,
            liquidityWalls,
            cvdRLUSD,
            cvd30s: fluxoCvd.cvd30s,
            cvd60s: fluxoCvd.cvd60s,
            cvd300s: fluxoCvd.cvd300s,
            cvdSlope: fluxoCvd.cvdSlope,
            vpinProxy60s: fluxoCvd.vpinProxy60s,
            priceDelta30s: fluxoCvd.priceDelta30s,
            priceDelta60s: fluxoCvd.priceDelta60s,
            velocityAcceleration: fluxoCvd.velocityAcceleration,
            signalAbsorptionDivergence: fluxoCvd.signalAbsorptionDivergence,
            ledgerFlow: fluxoLedger,
            candleContext,
            externalConfluence,
            exhaustionRadar,
            riskSummary,
            macroWhaleSummary,
            macroOnChain: macroOnChainState,
            macroRadar,
            dualScaleConfluence,
            orderBookVisual,
            slippageCompra: simulaCompra,
            slippageVenda: simulaVenda,
            vwap: vwapAtual > 0 ? vwapAtual : null
        };

        replaySessionBuffer.push(snapshotPayload);
        if (replaySessionBuffer.length > MAX_REPLAY_FRAMES) {
            replaySessionBuffer.shift();
        }

        salvarEstadoTelemetriaJSON(false);
        return snapshotPayload;
    } catch (err) {
        bookRpcGuardState.consecutiveErrors += 1;
        const errMsg = String(err?.message || "UNKNOWN_RPC_ERROR");
        const isOverloadOrTimeout = /too much load|too busy|timeout/i.test(errMsg);
        const backoffMs = isOverloadOrTimeout
            ? Math.min(12000 * Math.pow(2, bookRpcGuardState.consecutiveErrors - 1), 45000)
            : Math.min(5000 * bookRpcGuardState.consecutiveErrors, 20000);
        bookRpcGuardState.cooldownUntilMs = Date.now() + backoffMs;

        const shortReason = /too much load/i.test(errMsg)
            ? "RATE_LIMIT_TOO_MUCH_LOAD"
            : /too busy/i.test(errMsg)
                ? "SERVER_TOO_BUSY"
                : /timeout/i.test(errMsg)
                    ? "BOOK_OFFERS_TIMEOUT"
                    : errMsg.slice(0, 120);

        if (Date.now() - bookRpcGuardState.lastErrorLogMs > 5000) {
            bookRpcGuardState.lastErrorLogMs = Date.now();
            console.warn(`[BOOK RPC GUARD] ${shortReason} (#${bookRpcGuardState.consecutiveErrors}) -> pausa de ${(backoffMs / 1000).toFixed(0)}s (mantendo stream WSS ativo).`);
        }
        return null;
    }
}

let isTelemetryRunning = false;
let isReconnecting = false;
let reconnectAttempt = 0;
let lastConnectedAtMs = Date.now();
let latestTelemetrySnapshot = null;
let lastLedgerClosedMs = Date.now();

async function executarCicloTelemetry(force = false) {
    if (isTelemetryRunning) return latestTelemetrySnapshot;
    isTelemetryRunning = true;
    try {
        const dados = await coletarDadosTelemetry(force);
        if (dados) {
            latestTelemetrySnapshot = dados;
            io.emit('xrpl_telemetry', dados);
        }
        return dados;
    } finally {
        isTelemetryRunning = false;
    }
}

async function assinarStreamsXRPL() {
    await engine.client.request({
        command: "subscribe",
        streams: ["ledger", "transactions"]
    });
}

function agendarReconexaoXRPL(motivo = "DISCONNECTED") {
    if (isReconnecting) return;
    isReconnecting = true;

    if (Date.now() - lastConnectedAtMs > 25000) {
        reconnectAttempt = 0;
    }

    const delayMs = Math.min(3500 * Math.pow(2, reconnectAttempt), 30000);
    reconnectAttempt += 1;

    console.log(`[WSS FAILOVER] Motivo: ${motivo}. Tentativa #${reconnectAttempt} em ${(delayMs / 1000).toFixed(1)}s (selecionando nó por RTT)...`);

    setTimeout(async () => {
        let nextServer = engine.getCurrentServer();
        try {
            nextServer = await engine.selectFastestServer(true);
            await engine.connect();
            anexarListenersCliente();
            await assinarStreamsXRPL();
            lastConnectedAtMs = Date.now();
            lastLedgerClosedMs = Date.now();
            bookRpcGuardState.consecutiveErrors = 0;
            bookRpcGuardState.cooldownUntilMs = Date.now() + 1500;
            isReconnecting = false;
            console.log(`[RECONECTADO] Operando em ${engine.getCurrentServer()}`);
            setTimeout(() => {
                executarCicloTelemetry(true).catch(() => { });
            }, 1600);
        } catch (e) {
            console.error(`[FALHA RECONEXÃO] ${nextServer}: ${e.message}`);
            isReconnecting = false;
            agendarReconexaoXRPL("RETRY_AFTER_ERROR");
        }
    }, delayMs);
}

function anexarListenersCliente() {
    engine.client.removeAllListeners("disconnected");
    engine.client.removeAllListeners("ledgerClosed");
    engine.client.removeAllListeners("transaction");

    engine.client.on("disconnected", (code) => {
        agendarReconexaoXRPL(`CODE_${code}`);
    });

    engine.client.on("ledgerClosed", async () => {
        lastLedgerClosedMs = Date.now();
        await executarCicloTelemetry(false);
    });

    engine.client.on("transaction", (tx) => {
        registrarFluxoLedger(tx);
        const macroEvent = processarMovimentacaoMacroTx(tx);
        if (macroEvent) {
            io.emit('xrpl_macro_whale', macroEvent);
        }
        const trade = processarTradeMeta(tx);
        if (trade) {
            tradeHistory.unshift(trade);
            if (tradeHistory.length > 15) {
                tradeHistory.pop();
            }
            salvarEstadoTelemetriaJSON(false);
            io.emit('xrpl_trade', trade);
        }
    });
}

async function trocarServidorManualmente(targetUrl = null) {
    if (IS_TEST_MOCK_MODE) {
        const nextUrl = await engine.switchToServer(targetUrl);
        return {
            ok: true,
            serverUrl: nextUrl,
            nodeHealth: engine.getNodeHealthSummary()
        };
    }

    if (isReconnecting) {
        return {
            ok: false,
            error: 'RECONNECT_IN_PROGRESS',
            serverUrl: engine.getCurrentServer(),
            nodeHealth: engine.getNodeHealthSummary()
        };
    }

    isReconnecting = true;
    let nextServer = engine.getCurrentServer();
    try {
        nextServer = await engine.switchToServer(targetUrl);
        await engine.connect();
        anexarListenersCliente();
        await assinarStreamsXRPL();
        await engine.measureServerRTT(nextServer).catch(() => null);
        lastConnectedAtMs = Date.now();
        lastLedgerClosedMs = Date.now();
        bookRpcGuardState.consecutiveErrors = 0;
        bookRpcGuardState.cooldownUntilMs = 0;
        isReconnecting = false;
        console.log(`[HOT-SWAP WSS] Nó alternado manualmente para ${nextServer}`);
        await executarCicloTelemetry(true).catch(() => null);
        return {
            ok: true,
            serverUrl: nextServer,
            nodeHealth: engine.getNodeHealthSummary()
        };
    } catch (err) {
        console.error(`[ERRO HOT-SWAP WSS] ${nextServer}: ${err.message}`);
        isReconnecting = false;
        agendarReconexaoXRPL("MANUAL_SWITCH_FALLBACK");
        return {
            ok: false,
            error: err.message,
            serverUrl: engine.getCurrentServer(),
            nodeHealth: engine.getNodeHealthSummary()
        };
    }
}

function zerarAcumuladoresSessao() {
    cvdRLUSD = 0;
    totalVolumeRLUSDAcumulado = 0;
    totalVolumeXRPAcumulado = 0;
    vwapAtual = 0;
    tradeHistory = [];
    tradeEventsWindow = [];
    ledgerFlowEvents = [];
    midPriceHistory = [];
    midShiftBuffer = [];
    salvarEstadoTelemetriaJSON(true);
    io.emit('xrpl_trade_history', tradeHistory);
    io.emit('session_accumulators_reset', {
        ok: true,
        resetAtMs: Date.now()
    });
    return {
        ok: true,
        cvdRLUSD,
        vwapAtual,
        resetAtMs: Date.now()
    };
}

async function conectarComFallbackInicial() {
    await engine.selectFastestServer(false);
    const totalTentativas = Math.max(engine.servers.length * 2, 4);
    for (let i = 0; i < totalTentativas; i++) {
        const servidorAtual = engine.getCurrentServer();
        try {
            console.log(`[CONECTANDO] Tentando ${servidorAtual} (timeout ${engine.connectionTimeoutMs}ms)...`);
            await engine.connect();
            lastConnectedAtMs = Date.now();
            console.log(`[CONECTADO] Nó ativo: ${servidorAtual}`);
            return;
        } catch (err) {
            console.error(`[FALHA CONEXÃO] ${servidorAtual}: ${err.message}`);
            await engine.rotateServer();
        }
    }
    throw new Error("Não foi possível conectar a nenhum servidor WSS da XRPL na inicialização.");
}

const IS_TEST_MOCK_MODE = process.env.TEST_MOCK_MODE === 'true';

async function iniciarServidor() {
    if (!IS_TEST_MOCK_MODE) {
        await conectarComFallbackInicial();
        await engine.init();
        await carregarHistoricoExecucoes();
    }

    carregarRuntimeConfigJSON();
    carregarEstadoSwingsJSON();
    carregarEstadoTelemetriaJSON();

    io.on('connection', async (socket) => {
        syncUtcCycle(new Date());
        socket.emit('runtime_config_state', {
            config: runtimeConfig,
            dailySwings,
            utcDayKey: currentUtcDayKey,
            storageStats: obterResumoArmazenamento()
        });
        if (tickHistory.length > 0) {
            socket.emit('xrpl_tick_history', tickHistory);
        }
        if (latestTelemetrySnapshot) {
            socket.emit('xrpl_telemetry', latestTelemetrySnapshot);
        } else {
            const dadosIniciais = await executarCicloTelemetry(true);
            if (dadosIniciais) {
                socket.emit('xrpl_telemetry', dadosIniciais);
            }
        }
        if (tradeHistory.length > 0) {
            socket.emit('xrpl_trade_history', tradeHistory);
        }

        socket.on('update_runtime_config', async (patch) => {
            if (!patch || typeof patch !== 'object') return;
            if (Number.isFinite(Number(patch.minSwingLegPct))) {
                runtimeConfig.minSwingLegPct = Math.max(0.10, Math.min(20.0, Number(patch.minSwingLegPct)));
            }
            if (Number.isFinite(Number(patch.reversalConfirmPct))) {
                runtimeConfig.reversalConfirmPct = Math.max(0.05, Math.min(10.0, Number(patch.reversalConfirmPct)));
            }
            if (Number.isFinite(Number(patch.minCandles5mBetweenPivots))) {
                runtimeConfig.minCandles5mBetweenPivots = Math.max(1, Math.min(30, Math.round(Number(patch.minCandles5mBetweenPivots))));
            }
            if (Number.isFinite(Number(patch.ofiThreshold))) {
                runtimeConfig.ofiThreshold = Math.max(0.1, Math.min(0.99, Number(patch.ofiThreshold)));
            }
            if (Number.isFinite(Number(patch.slippageAmountRlusd))) {
                runtimeConfig.slippageAmountRlusd = Math.max(10, Math.min(1000000, Number(patch.slippageAmountRlusd)));
            }
            if (Number.isFinite(Number(patch.whaleThresholdRlusd))) {
                runtimeConfig.whaleThresholdRlusd = Math.max(50, Math.min(10000000, Number(patch.whaleThresholdRlusd)));
                tradeHistory = tradeHistory.map(t => ({
                    ...t,
                    isWhale: Number(t.amountRLUSD) >= runtimeConfig.whaleThresholdRlusd
                }));
                io.emit('xrpl_trade_history', tradeHistory);
            }
            if (Number.isFinite(Number(patch.whaleThresholdXrp))) {
                runtimeConfig.whaleThresholdXrp = Math.max(100, Math.min(100000000, Number(patch.whaleThresholdXrp)));
            }
            if (Number.isFinite(Number(patch.pollingIntervalMs))) {
                runtimeConfig.pollingIntervalMs = Math.max(1500, Math.min(30000, Math.round(Number(patch.pollingIntervalMs))));
            }
            if (typeof patch.emaTrendFilter === 'boolean') {
                runtimeConfig.emaTrendFilter = patch.emaTrendFilter;
            }
            if (typeof patch.enableTelegramAlerts === 'boolean') {
                runtimeConfig.enableTelegramAlerts = patch.enableTelegramAlerts;
            }
            salvarRuntimeConfigJSON();
            io.emit('runtime_config_state', {
                config: runtimeConfig,
                dailySwings,
                utcDayKey: currentUtcDayKey,
                storageStats: obterResumoArmazenamento()
            });
            await executarCicloTelemetry(true);
        });

        socket.on('request_storage_stats', () => {
            socket.emit('telemetry_storage_stats', obterResumoArmazenamento());
        });

        socket.on('prune_telemetry_history', async (payload) => {
            const keepHours = Number(payload?.keepHours ?? 0);
            const stats = podarHistoricoTelemetria(keepHours);
            io.emit('xrpl_tick_history_replaced', tickHistory);
            io.emit('telemetry_storage_stats', stats);
            await executarCicloTelemetry(true);
        });

        socket.on('switch_xrpl_node', async (payload) => {
            const result = await trocarServidorManualmente(payload?.serverUrl || null);
            socket.emit('xrpl_node_switched', result);
            if (result.ok) {
                io.emit('xrpl_node_health', result.nodeHealth);
            }
        });

        socket.on('reset_session_accumulators', async () => {
            const result = zerarAcumuladoresSessao();
            socket.emit('session_accumulators_reset', result);
            await executarCicloTelemetry(true).catch(() => null);
        });
    });

    app.get('/api/health', (_req, res) => {
        const connected = IS_TEST_MOCK_MODE ? true : Boolean(engine.client && engine.client.isConnected());
        const nodeHealth = engine.getNodeHealthSummary();
        res.json({
            ok: connected,
            service: 'xrpl-telemetry',
            serverUrl: engine.getCurrentServer(),
            activeRttMs: nodeHealth.activeRttMs,
            nodeHealth,
            connected,
            isReconnecting,
            reconnectAttempt,
            utcDayKey: currentUtcDayKey,
            lastTelemetryRunMs,
            uptimeSec: Math.round(process.uptime())
        });
    });

    app.use(express.json());

    app.get('/api/state', (_req, res) => {
        res.json({
            ok: true,
            utcDayKey: currentUtcDayKey,
            nodeHealth: engine.getNodeHealthSummary(),
            riskSummary: latestTelemetrySnapshot?.riskSummary || null,
            macroOnChain: macroOnChainState,
            runtimeConfig,
            dailySwings,
            pivotState,
            telemetry: latestTelemetrySnapshot
        });
    });

    app.get('/api/replay', (_req, res) => {
        res.json({
            ok: true,
            count: replaySessionBuffer.length,
            frames: replaySessionBuffer
        });
    });

    app.post('/api/replay/step', (req, res) => {
        const frame = req.body?.frame || req.body;
        if (!frame || typeof frame !== 'object' || !Number.isFinite(Number(frame.midPrice))) {
            return res.status(400).json({ ok: false, error: 'invalid_replay_frame' });
        }
        latestTelemetrySnapshot = frame;
        io.emit('xrpl_telemetry', frame);
        return res.json({ ok: true, riskSummary: frame.riskSummary || null });
    });

    app.post('/api/node/switch', async (req, res) => {
        const result = await trocarServidorManualmente(req.body?.serverUrl || null);
        if (!result.ok) {
            return res.status(409).json(result);
        }
        return res.json(result);
    });

    app.post('/api/session/reset', async (_req, res) => {
        const result = zerarAcumuladoresSessao();
        await executarCicloTelemetry(true).catch(() => null);
        return res.json(result);
    });

    app.get('/api/export', (req, res) => {
        const format = String(req.query?.format || 'json').toLowerCase();
        const snap = latestTelemetrySnapshot || {};
        const stamp = new Date().toISOString().replace(/[:.]/g, '-');

        const report = {
            exportedAtIso: new Date().toISOString(),
            utcDayKey: currentUtcDayKey,
            serverUrl: engine.getCurrentServer(),
            nodeHealth: engine.getNodeHealthSummary(),
            metrics: {
                midPrice: snap.midPrice ?? null,
                bestBid: snap.bestBid ?? null,
                bestAsk: snap.bestAsk ?? null,
                spreadNominal: snap.spreadNominal ?? null,
                spreadPercentual: snap.spreadPercentual ?? null,
                vwap: snap.vwap ?? vwapAtual,
                cvdRLUSD: snap.cvdRLUSD ?? cvdRLUSD,
                cvd60s: snap.cvd60s ?? null,
                obiTop5: snap.obiTop5 ?? null,
                obiTop20: snap.obiTop20 ?? null
            },
            runtimeConfig,
            dailySwings,
            macroOnChain: macroOnChainState,
            recentTrades: tradeHistory.slice(0, 15)
        };

        if (format === 'csv') {
            const csvEscape = (val) => {
                if (val === null || val === undefined) return '';
                const s = String(val).replace(/"/g, '""');
                return /[",\n\r]/.test(s) ? `"${s}"` : s;
            };
            const lines = [
                'secao,chave,valor_1,valor_2,valor_3,valor_4',
                ['META', 'exportedAtIso', report.exportedAtIso, report.utcDayKey, report.serverUrl, ''].map(csvEscape).join(','),
                ['METRICAS', 'midPrice', report.metrics.midPrice, 'bestBid', report.metrics.bestBid, report.metrics.bestAsk].map(csvEscape).join(','),
                ['METRICAS', 'vwap', report.metrics.vwap, 'cvdRLUSD', report.metrics.cvdRLUSD, report.metrics.spreadPercentual].map(csvEscape).join(','),
                ['CONFIG', 'minSwingLegPct', runtimeConfig.minSwingLegPct, 'reversalConfirmPct', runtimeConfig.reversalConfirmPct, runtimeConfig.minCandles5mBetweenPivots].map(csvEscape).join(','),
                ...dailySwings.map((sw, idx) => [
                    'PIVOT_24H',
                    idx + 1,
                    sw.timeLabel || '',
                    sw.kind || '',
                    sw.price ?? '',
                    sw.legMovePct ?? ''
                ].map(csvEscape).join(',')),
                ...tradeHistory.slice(0, 15).map((tr, idx) => [
                    'TRADE',
                    idx + 1,
                    tr.horario || '',
                    tr.side || '',
                    tr.price ?? '',
                    tr.amountRLUSD ?? ''
                ].map(csvEscape).join(','))
            ];
            res.setHeader('Content-Type', 'text/csv; charset=utf-8');
            res.setHeader('Content-Disposition', `attachment; filename="xrpl-telemetry-${stamp}.csv"`);
            return res.send(lines.join('\n'));
        }

        res.setHeader('Content-Type', 'application/json; charset=utf-8');
        res.setHeader('Content-Disposition', `attachment; filename="xrpl-telemetry-${stamp}.json"`);
        return res.send(JSON.stringify(report, null, 2));
    });

    if (!IS_TEST_MOCK_MODE) {
        anexarListenersCliente();
        await assinarStreamsXRPL();
        atualizarContextoMacroOnChain(true).catch(() => { });
        setInterval(() => {
            atualizarContextoMacroOnChain(false).catch(() => { });
        }, 60000);
        lastLedgerClosedMs = Date.now();
        let lastHighRttFailoverMs = Date.now();

        setInterval(async () => {
            const now = Date.now();
            if (!isReconnecting && (!engine.client || !engine.client.isConnected())) {
                agendarReconexaoXRPL("SOCKET_DISCONNECTED_WATCHDOG");
                return;
            }
            if (!isReconnecting && now - lastLedgerClosedMs > (config.SILENT_LEDGER_TIMEOUT_MS || 45000)) {
                await engine.disconnect();
                agendarReconexaoXRPL("SILENT_LEDGER_TIMEOUT");
                return;
            }
            const nodeSummary = engine.getNodeHealthSummary();
            const activeRtt = Number(nodeSummary?.activeRttMs || 0);
            const otherHealthyRtts = Array.isArray(nodeSummary?.nodes)
                ? nodeSummary.nodes
                    .filter(n => n && n.healthy && n.url !== nodeSummary.activeServer && Number.isFinite(Number(n.rttMs)))
                    .map(n => Number(n.rttMs))
                : [];
            const bestAlternativeRtt = otherHealthyRtts.length > 0 ? Math.min(...otherHealthyRtts) : Infinity;

            if (!isReconnecting && activeRtt > 900 && (bestAlternativeRtt + 250) < activeRtt && (now - lastHighRttFailoverMs) >= 60000) {
                lastHighRttFailoverMs = now;
                console.warn(`[LATENCIA ALTA] Nó ${engine.getCurrentServer()} (${activeRtt}ms) mais lento que alternativa (${bestAlternativeRtt}ms). Rotacionando...`);
                await engine.disconnect();
                agendarReconexaoXRPL("HIGH_RTT_FAILOVER");
                return;
            }
            const { minIntervalMs } = getAdaptiveBookCadence();
            const backupGapMs = Math.max(minIntervalMs * 2, 12000);
            if (!isReconnecting && now >= bookRpcGuardState.cooldownUntilMs && now - lastTelemetryRunMs >= backupGapMs) {
                await executarCicloTelemetry(false);
            }
        }, 5000);
    } else {
        app.use(express.json());
        app.post('/__test__/emit', (req, res) => {
            const { event, payload } = req.body || {};
            if (!event) return res.status(400).json({ ok: false, error: 'event_required' });
            if (event === 'xrpl_tick_history' && Array.isArray(payload)) {
                tickHistory = payload;
            } else if (event === 'xrpl_trade' && payload) {
                tradeHistory.unshift(payload);
            }
            io.emit(event, payload);
            return res.json({ ok: true });
        });
    }

    const PORT = parseInt(process.env.PORT || '3000', 10);
    server.listen(PORT, () => {
        console.log(`===============================================================`);
        console.log(` SERVER TELEMETRIA ONLINE: http://localhost:${PORT}`);
        console.log(`===============================================================`);
    });

    const flushAndExit = (signal) => {
        try {
            salvarEstadoSwingsJSON();
            salvarEstadoTelemetriaJSON(true);
            console.log(`[PERSISTENCIA] Estado salvo com sucesso antes de encerrar (${signal}).`);
        } catch (err) {
            console.error("[ERRO FLUSH SAIDA]", err.message);
        }
        process.exit(0);
    };

    process.once('SIGINT', () => flushAndExit('SIGINT'));
    process.once('SIGTERM', () => flushAndExit('SIGTERM'));
}

if (require.main === module) {
    iniciarServidor();
}

module.exports = {
    iniciarServidor,
    calcularMidEstabilizado,
    parseOffer,
    calcularSlippage,
    calcularOBI,
    registrarFluxoLedger,
    resumirFluxoLedger,
    avaliarCvdEAbsorcao,
    avaliarRadarExaustaoCorredor,
    avaliarContextoCandles,
    atualizarCandlesAgregados,
    avaliarReguaMacroGlobal,
    calcularConfluenciaDualScale,
    syncUtcCycle
};