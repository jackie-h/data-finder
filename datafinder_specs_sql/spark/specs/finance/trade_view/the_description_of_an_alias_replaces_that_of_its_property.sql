CREATE SCHEMA IF NOT EXISTS `reporting`
CREATE OR REPLACE VIEW `reporting`.`trade_prices_described` (`symbol` COMMENT 'The symbol of the instrument traded', `execution_price` COMMENT 'The price the trade was executed at, before fees', `in_z`, `out_z`) AS SELECT t0.sym AS `symbol`, t0.price AS `execution_price`, t0.in_z AS `in_z`, t0.out_z AS `out_z` FROM trading.trades AS t0
