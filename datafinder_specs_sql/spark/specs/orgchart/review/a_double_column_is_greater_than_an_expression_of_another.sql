SELECT t0.id AS `Id` FROM hr.reviews AS t0 WHERE t0.rating > t0.target_rating * 1.5 AND t0.in_z <= '2024-06-01 00:00:00' AND (t0.out_z > '2024-06-01 00:00:00' OR t0.out_z IS NULL) ORDER BY t0.id ASC
