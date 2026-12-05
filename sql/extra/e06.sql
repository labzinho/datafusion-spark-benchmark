-- E6. Consultas que precisam de muita memória de trabalho (tabelas hash grandes e ordenação)

-- nome: um_grupo_por_pedido
select l_orderkey, sum(l_extendedprice * (1 - l_discount)) as receita, count(*) as itens
from lineitem
group by l_orderkey

-- nome: ordena_tudo (ordena o lineitem inteiro por uma coluna de texto)
select l_orderkey, l_partkey, l_comment
from lineitem
order by l_comment

-- nome: join_grande (lineitem × orders sem filtro)
select o_orderpriority, count(*) as itens, sum(l_extendedprice) as valor
from lineitem
join orders on l_orderkey = o_orderkey
group by o_orderpriority
