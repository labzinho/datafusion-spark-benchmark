-- E10. Mesma SQL, mesma resposta? Casos de borda (o Spark 4 vem com o modo ANSI LIGADO por padrão)

-- nome: divisao_por_zero
select 1 / 0 as r

-- nome: divisao_inteira
select 7 / 2 as r

-- nome: overflow_inteiro
select cast(2147483647 as int) + cast(1 as int) as r

-- nome: texto_para_numero
select cast('12a' as int) as r

-- nome: media_de_decimal
select avg(x) as r from (values (cast(1.00 as decimal(15,2))), (cast(2.00 as decimal(15,2))), (cast(2.00 as decimal(15,2)))) as t(x)

-- nome: nan_e_maximo
select max(x) as r from (values (cast(1.0 as double)), (cast('NaN' as double))) as t(x)

-- nome: nan_igual_nan
select cast('NaN' as double) = cast('NaN' as double) as r

-- nome: fim_do_mes
select date '2024-01-31' + interval '1' month as r

-- nome: data_invalida
select cast('2024-02-30' as date) as r

-- nome: modulo_negativo
select -7 % 3 as r

-- nome: not_in_com_nulo
select count(*) as r from (values (1), (2)) as t(x) where x not in (select * from (values (1), (null)) as u(y))

-- nome: arredonda_meio
select round(2.5) as r, round(cast(2.5 as double)) as r_double

-- nome: concat_com_nulo
select concat('a', null, 'b') as r
