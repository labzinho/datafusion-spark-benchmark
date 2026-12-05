-- E3. Agregação com poucos e com muitos grupos (o mesmo texto nos dois motores)

-- nome: poucos_grupos (Q1: 4 grupos)
select l_returnflag, l_linestatus, sum(l_quantity) as qtd, sum(l_extendedprice * (1 - l_discount)) as receita,
       avg(l_discount) as desconto_medio, count(*) as itens
from lineitem
where l_shipdate <= date '1998-09-02'
group by l_returnflag, l_linestatus

-- nome: um_grupo_por_pedido (GROUP BY l_orderkey: 1,5 milhão de grupos por unidade de SF)
select l_orderkey, sum(l_extendedprice * (1 - l_discount)) as receita, count(*) as itens
from lineitem
group by l_orderkey

-- nome: peca_fornecedor (duas chaves: ~800 mil grupos por unidade de SF)
select l_partkey, l_suppkey, sum(l_quantity) as qtd
from lineitem
group by l_partkey, l_suppkey

-- nome: pedidos_distintos (count distinct)
select count(distinct l_orderkey) as pedidos
from lineitem
