CREATE DATABASE IF NOT EXISTS `reporting`
CREATE OR REPLACE VIEW `reporting`.`trade_prices` AS SELECT t0.sym AS "symbol", t0.price AS "price", t0.in_z AS "in_z", t0.out_z AS "out_z" FROM trading.trades AS t0
