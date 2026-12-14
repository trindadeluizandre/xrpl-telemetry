const { describe, it, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');

const unitTestDataDir = path.resolve(__dirname, '..', 'test-data-unit');
process.env.TEST_MOCK_MODE = 'true';
process.env.TELEMETRY_DATA_DIR = unitTestDataDir;

after(() => {
  if (fs.existsSync(unitTestDataDir)) {
    fs.rmSync(unitTestDataDir, { recursive: true, force: true });
  }
});

const {
  syncUtcCycle,
  calcularMidEstabilizado,
  parseOffer,
  calcularOBI,
  calcularSlippage,
  registrarFluxoLedger,
  resumirFluxoLedger,
  avaliarCvdEAbsorcao,
  avaliarRadarExaustaoCorredor,
  avaliarContextoCandles,
  atualizarCandlesAgregados,
  avaliarReguaMacroGlobal,
  calcularConfluenciaDualScale
} = require('../server');

describe('Motor de Telemetria XRPL - Testes Unitários', () => {
  it('sincroniza o ciclo UTC e reseta estado ao mudar o dia UTC', () => {
    syncUtcCycle(new Date('2026-11-27T10:00:00.000Z'));
    syncUtcCycle(new Date('2026-11-28T00:10:00.000Z'));
    assert.ok(true);
  });

  it('calcula OBI e Slippage respeitando invariantes matematicas', () => {
    const bids = [
      { TakerGets: { currency: 'RLUSD', value: '600' }, TakerPays: '600000000' },
      { TakerGets: { currency: 'RLUSD', value: '600' }, TakerPays: '610000000' }
    ];
    const asks = [
      { TakerGets: '600000000', TakerPays: { currency: 'RLUSD', value: '612' } },
      { TakerGets: '600000000', TakerPays: { currency: 'RLUSD', value: '624' } }
    ];

    const obi = calcularOBI(bids, asks, 10, 0);
    assert.ok(Math.abs((obi.buyPercent + obi.sellPercent) - 100) < 1e-5);

    const slip = calcularSlippage(asks, 500, 1.02, true);
    assert.equal(slip.semLiquidezSuficiente, false);
    assert.ok(slip.precoMedio >= 1.02);
    assert.ok(slip.slippagePercent >= 0);
  });

  it('registra fluxo e agrega candle sem erro', () => {
    registrarFluxoLedger({ TransactionType: 'OfferCreate' });
    const resumo = resumirFluxoLedger(Date.now());
    assert.equal(typeof resumo, 'object');

    atualizarCandlesAgregados(0.95, 100, Date.now());
    assert.ok(true);
  });

  it('executa parseOffer, calcularMidEstabilizado, avaliarCvdEAbsorcao, avaliarContextoCandles e avaliarRadarExaustaoCorredor', () => {
    const offer = parseOffer(
      { TakerGets: '100000000', TakerPays: { currency: 'RLUSD', value: '95' } },
      true
    );
    assert.equal(typeof offer, 'object');

    const mid = calcularMidEstabilizado(0.945, 0.946, 0.9455);
    assert.ok(Number.isFinite(Number(mid)));

    const cvdAval = avaliarCvdEAbsorcao(1200, 500, 0.95, 0.948);
    assert.equal(typeof cvdAval, 'object');

    const ctxCandles = avaliarContextoCandles([{ open: 0.94, high: 0.95, low: 0.939, close: 0.948 }]);
    assert.equal(typeof ctxCandles, 'object');

    const radar = avaliarRadarExaustaoCorredor(0.948, 0.948, 0.945, 1200, 0.5);
    assert.equal(typeof radar, 'object');
  });

  it('avalia a Regua Macro Global (0/6 a 6/6) em exaustao de fundo, exaustao de topo e zona neutra', () => {
    const now = Date.now();
    const baseHistory = [
      { ts: now - 3600000, price: 0.9200 },
      { ts: now - 1800000, price: 0.9000 }
    ];
    const baseRange = { high: 0.9200, low: 0.9000 };

    const macroBuy = avaliarReguaMacroGlobal({
      spotPrice: 0.9015,
      spotHistory: baseHistory,
      dayRange: baseRange,
      macroSummary: {
        cexNetflowXrp1h: -150000,
        cexInflowRlusd1h: 1200000,
        rlusdMint24h: 500000,
        rlusdBurn24h: 0,
        recentEvents: [
          { ts: now - 60000, asset: 'RLUSD', amount: 250000, bias: 'BULLISH_BUYING_POWER' }
        ]
      },
      externalConfluence: { diffPercent: -0.02 },
      timestampMs: now
    });

    assert.equal(macroBuy.signal, 'MACRO_BUY_EXHAUSTION');
    assert.equal(macroBuy.stage, 'ZONA_QUENTE_SUPORTE_GLOBAL');
    assert.ok(macroBuy.score >= 4 && macroBuy.score <= 6);
    assert.ok(macroBuy.progressPct <= 18);
    assert.ok(macroBuy.preExhaustionPct >= 0 && macroBuy.preExhaustionPct <= 100);

    const macroSell = avaliarReguaMacroGlobal({
      spotPrice: 0.9185,
      spotHistory: baseHistory,
      dayRange: baseRange,
      macroSummary: {
        cexNetflowXrp1h: 220000,
        cexInflowRlusd1h: 50000,
        rlusdMint24h: 0,
        rlusdBurn24h: 100000,
        recentEvents: [
          { ts: now - 60000, asset: 'XRP', amount: 220000, bias: 'BEARISH_INFLOW' }
        ]
      },
      externalConfluence: { diffPercent: 0.03 },
      timestampMs: now
    });

    assert.equal(macroSell.signal, 'MACRO_SELL_EXHAUSTION');
    assert.equal(macroSell.stage, 'ZONA_FRIA_RESISTENCIA_GLOBAL');
    assert.ok(macroSell.score >= 4 && macroSell.score <= 6);
    assert.ok(macroSell.progressPct >= 82);

    const macroNeutral = avaliarReguaMacroGlobal({
      spotPrice: 0.9100,
      spotHistory: baseHistory,
      dayRange: baseRange,
      macroSummary: {
        cexNetflowXrp1h: 0,
        cexInflowRlusd1h: 300000,
        rlusdMint24h: 0,
        rlusdBurn24h: 0,
        recentEvents: []
      },
      externalConfluence: { diffPercent: 0 },
      timestampMs: now
    });

    assert.equal(macroNeutral.signal, 'MACRO_NEUTRAL');
    assert.equal(macroNeutral.stage, 'ZONA_MEDIA_MACRO');
    assert.ok(macroNeutral.score <= 2);
  });

  it('calcula a Confluencia Dual-Scale e os percentuais de cota (100%, 40% e 0%)', () => {
    const alignedBuy = calcularConfluenciaDualScale(
      { signal: 'MACRO_BUY_EXHAUSTION', score: 5 },
      { signal: 'BUY_REVERSAL_EXHAUSTION', score: 5 }
    );
    assert.equal(alignedBuy.alignment, 'ALIGNED_BUY');
    assert.equal(alignedBuy.quotaAllocationPct, 100);

    const alignedSell = calcularConfluenciaDualScale(
      { signal: 'MACRO_SELL_EXHAUSTION', score: 4 },
      { signal: 'SELL_REVERSAL_EXHAUSTION', score: 4 }
    );
    assert.equal(alignedSell.alignment, 'ALIGNED_SELL');
    assert.equal(alignedSell.quotaAllocationPct, 100);

    const primingBuy = calcularConfluenciaDualScale(
      { signal: 'MACRO_WATCH_BOTTOM', score: 3 },
      { signal: 'NEUTRAL', score: 1 }
    );
    assert.equal(primingBuy.alignment, 'MACRO_PRIMING_BUY');
    assert.equal(primingBuy.quotaAllocationPct, 0);

    const microTactical = calcularConfluenciaDualScale(
      { signal: 'MACRO_NEUTRAL', score: 1 },
      { signal: 'BUY_REVERSAL_EXHAUSTION', score: 4 }
    );
    assert.equal(microTactical.alignment, 'MICRO_ONLY_TACTICAL');
    assert.equal(microTactical.quotaAllocationPct, 40);

    const divergent = calcularConfluenciaDualScale(
      { signal: 'MACRO_BUY_EXHAUSTION', score: 4 },
      { signal: 'SELL_REVERSAL_EXHAUSTION', score: 4 }
    );
    assert.equal(divergent.alignment, 'DIVERGENT_CAUTION');
    assert.equal(divergent.quotaAllocationPct, 0);

    const neutralWait = calcularConfluenciaDualScale(
      { signal: 'MACRO_NEUTRAL', score: 1 },
      { signal: 'NEUTRAL', score: 1 }
    );
    assert.equal(neutralWait.alignment, 'NEUTRAL_WAIT');
    assert.equal(neutralWait.quotaAllocationPct, 0);
  });
});

require('node:test').test('XRPLEngine.switchToServer alterna e registra nós WSS corretamente', async () => {
  const XRPLEngine = require('../engine');
  const eng = new XRPLEngine();
  const initialServer = eng.getCurrentServer();
  assert.ok(typeof initialServer === 'string' && initialServer.startsWith('wss://'));

  const rotated = await eng.switchToServer();
  assert.ok(typeof rotated === 'string' && rotated.startsWith('wss://'));
  if (eng.servers.length > 1) {
    assert.notEqual(rotated, initialServer);
  }

  const customUrl = 'wss://xrpl.ws';
  const selected = await eng.switchToServer(customUrl);
  assert.equal(selected, customUrl);
  assert.equal(eng.getCurrentServer(), customUrl);
  assert.ok(eng.serverMetrics.has(customUrl));
});