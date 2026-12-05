-- E7. Consultas curtas, com parâmetros sorteados a cada execução ({k}, {ano}, {cliente})

-- nome: pedido
select o_orderkey, o_orderstatus, o_totalprice, o_orderdate
from orders
where o_orderkey = {k}

-- nome: receita_do_ano
select sum(l_extendedprice * l_discount) as receita
from lineitem
where l_shipdate >= date '{ano}-01-01' and l_shipdate < date '{ano}-04-01'
  and l_discount between 0.05 and 0.07 and l_quantity < 24

-- nome: ultimos_pedidos_do_cliente
select o_orderkey, o_orderdate, o_totalprice
from orders
where o_custkey = {cliente}
order by o_orderdate desc
limit 10
