CREATE SCHEMA IF NOT EXISTS `reporting`
CREATE OR REPLACE VIEW `reporting`.`trade_prices_commented` (`symbol` COMMENT 'The symbol of the instrument traded', `price` COMMENT 'The price at which trade was executed', `double_price`, `in_z`, `out_z`) AS SELECT t0.sym AS `symbol`, t0.price AS `price`, t0.price * 2 AS `double_price`, t0.in_z AS `in_z`, t0.out_z AS `out_z` FROM trading.trades AS t0
