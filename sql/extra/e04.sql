-- E4. Joins. A consulta abaixo filtra `orders` com um LIKE: nenhum otimizador sabe, ANTES de executar,
-- quantas linhas sobram (são poucas). Quem decide o tipo de join só com estimativas prepara um join
-- grande; quem replaneja com o tamanho REAL (o AQE do Spark) pode trocar por broadcast no meio do caminho.

-- nome: estimativa_errada
select c_mktsegment, count(*) as itens, sum(l_extendedprice) as valor
from lineitem
join orders on l_orderkey = o_orderkey
join customer on o_custkey = c_custkey
where o_comment like '%unusual%accounts%'
group by c_mktsegment
