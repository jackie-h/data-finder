SELECT t0.id AS `Id`, t1.legal_name AS `Firm LegalName` FROM org.persons AS t0 LEFT OUTER JOIN org.firms AS t1 ON (t0.firm_id = t1.id AND t1.flag IS NULL AND t0.flag IS NOT NULL) ORDER BY t0.id ASC
