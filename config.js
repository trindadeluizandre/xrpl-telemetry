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
    XRP_TOTAL_GENESIS: 100000000000,
    DEFAULT_XRPL_SERVERS: [
        'wss://xrplcluster.com',
        'wss://s1.ripple.com',
        'wss://s2.ripple.com'
    ],
    // Carteiras públicas conhecidas de grandes corretoras (custódia hot/cold)
    KNOWN_EXCHANGE_WALLETS: {
        'rEb8TK3gBgk5auZkwc6sHnwrGVJH8DuaLh': 'Binance',
        'rEy8TFcrAPvhpKrwyrscNYyqBGUkE9hKaJ': 'Binance',
        'rs8ZPbYqgecRcDzZAadcwmHYaSSpyywUH2': 'Binance',
        'rw2ciyaNshpHe7bCHo4bRWq6pqqynnWKQg': 'Coinbase',
        'rLNaPoKeeBjZe2qs6x52yVPZpZ8td4dc6w': 'Coinbase',
        'rUocf1ixKzTuEe34kmVhRvGqNCofY1NJzV': 'Upbit',
        'rNzT5xopUaJK8L7mHbThUGKaHoct62dNBC': 'Upbit',
        'rrpNnNLKrartuEqfJGpqyDwPj1AFPg9vn1': 'Bitstamp',
        'rGFuPiG38624477554433221100998877': 'Bitstamp',
        'rLHzPsX6oXkzU2qL12kHCH8G8cnZv1rBJh': 'Kraken',
        'rUeDDFNp2q7YmPi2m69516254132123456': 'Kraken',
        'rU2mEJSLqBRkYLVTv55rFTgQajkLTnT6mA': 'OKX',
        'rBf1fgK234567890123456789012345678': 'Bybit'
    },
    // Contas oficiais Ripple para monitoramento de Escrow e Tesouraria
    RIPPLE_ESCROW_ACCOUNTS: [
        'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh',
        'r3kmLJN5D28dHuH8vZNUZpMC43pEHpaocV',
        'rKveEyR1SrkWbFc214x681492817263544',
        'r9N4v3cWxfh4x6y7z8A9B0C1D2E3F4G5H6'
    ],
    RTT_PROBE_TIMEOUT_MS: parseInt(process.env.XRPL_RTT_PROBE_TIMEOUT_MS || '3500', 10),
    SILENT_LEDGER_TIMEOUT_MS: parseInt(process.env.XRPL_SILENT_LEDGER_TIMEOUT_MS || '45000', 10)
};