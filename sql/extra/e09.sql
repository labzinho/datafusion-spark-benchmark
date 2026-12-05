-- E9. O mesmo cálculo de quatro jeitos: função nativa do motor, UDF Python linha a linha e UDF vetorizada.
-- As UDFs são registradas pelo processo do motor (ambiente/motor/motor.py) ao subir a sessão.

-- nome: nativa
select sum(round(cast(l_extendedprice as double) * (1 - cast(l_discount as double)) * (1 + cast(l_tax as double)), 2)) as total
from lineitem

-- nome: udf_linha
select sum(liquido_linha(cast(l_extendedprice as double), cast(l_discount as double), cast(l_tax as double))) as total
from lineitem

-- nome: udf_vetorizada
select sum(liquido_vetor(cast(l_extendedprice as double), cast(l_discount as double), cast(l_tax as double))) as total
from lineitem
