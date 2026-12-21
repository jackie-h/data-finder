CREATE DATABASE IF NOT EXISTS `reporting`
CREATE OR REPLACE VIEW `reporting`.`trade_prices_commented` AS SELECT t0.sym AS "symbol", t0.price AS "price", t0.price * 2 AS "double_price", t0.in_z AS "in_z", t0.out_z AS "out_z" FROM trading.trades AS t0
ALTER TABLE `reporting`.`trade_prices_commented` MODIFY COLUMN `symbol` COMMENT 'The symbol of the instrument traded'
ALTER TABLE `reporting`.`trade_prices_commented` MODIFY COLUMN `price` COMMENT 'The price at which trade was executed'
ALTER TABLE `reporting`.`trade_prices_commented` MODIFY COLUMN `double_price` COMMENT 'The price after the 2x markup'
