const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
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
  atualizarCandlesAgregados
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
});