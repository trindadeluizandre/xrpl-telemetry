require('dotenv').config();
const xrpl = require('xrpl');

// Converte "RLUSD" para a representação Hexadecimal de 40 caracteres exigida pela XRPL
const rlusdHex = xrpl.convertStringToHex('RLUSD').padEnd(40, '0');

module.exports = {
    // Parâmetros de Protocolo e Conexão
    RLUSD_ISSUER: (process.env.RLUSD_ISSUER || 'rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De').trim(),
    CURRENCY_XRP: 'XRP',
    CURRENCY_RLUSD: rlusdHex,
    RLUSD_ASCII: 'RLUSD',
    DEFAULT_XRPL_SERVERS: [
        'wss://xrplcluster.com',
        'wss://s1.ripple.com',
        'wss://s2.ripple.com'
    ],
    RTT_PROBE_TIMEOUT_MS: parseInt(process.env.XRPL_RTT_PROBE_TIMEOUT_MS || '3500', 10),
    SILENT_LEDGER_TIMEOUT_MS: parseInt(process.env.XRPL_SILENT_LEDGER_TIMEOUT_MS || '45000', 10)
};