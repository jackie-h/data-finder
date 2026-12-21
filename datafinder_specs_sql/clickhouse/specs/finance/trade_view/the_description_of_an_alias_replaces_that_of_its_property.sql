CREATE DATABASE IF NOT EXISTS `reporting`
CREATE OR REPLACE VIEW `reporting`.`trade_prices_described` AS SELECT t0.sym AS "symbol", t0.price AS "execution_price", t0.in_z AS "in_z", t0.out_z AS "out_z" FROM trading.trades AS t0
ALTER TABLE `reporting`.`trade_prices_described` MODIFY COLUMN `symbol` COMMENT 'The symbol of the instrument traded'
ALTER TABLE `reporting`.`trade_prices_described` MODIFY COLUMN `execution_price` COMMENT 'The price the trade was executed at, before fees'
