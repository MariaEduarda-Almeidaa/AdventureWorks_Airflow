-- 1. Indicadores gerais de vendas
SELECT
    COUNT(*) AS total_registros,
    SUM(quantidade_pedido) AS quantidade_vendida,
    ROUND(SUM(total_linha), 2) AS faturamento_total,
    ROUND(SUM(valor_imposto), 2) AS total_impostos,
    ROUND(SUM(frete), 2) AS total_frete
FROM dw.fato_vendas;


-- 2. Quantidade de pedidos e ticket médio
SELECT
    COUNT(DISTINCT numero_pedido_venda) AS total_pedidos,
    ROUND(
        SUM(total_linha) /
        NULLIF(COUNT(DISTINCT numero_pedido_venda), 0),
        2
    ) AS ticket_medio
FROM dw.fato_vendas;


-- 3. Faturamento por ano
SELECT
    d.ano,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_data d
    ON f.chave_data_pedido = d.chave_data
GROUP BY d.ano
ORDER BY d.ano;


-- 4. Faturamento por mês
SELECT
    d.ano,
    d.numero_mes,
    d.nome_mes,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_data d
    ON f.chave_data_pedido = d.chave_data
GROUP BY d.ano, d.numero_mes, d.nome_mes
ORDER BY d.ano, d.numero_mes;


-- 5. Top 10 produtos por faturamento
SELECT
    p.id_produto,
    p.nome_produto,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_produto p
    ON f.chave_produto = p.chave_produto
GROUP BY p.id_produto, p.nome_produto
ORDER BY faturamento DESC
LIMIT 10;


-- 6. Faturamento por categoria de produto
SELECT
    p.nome_categoria,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_produto p
    ON f.chave_produto = p.chave_produto
GROUP BY p.nome_categoria
ORDER BY faturamento DESC;


-- 7. Top 10 clientes por faturamento
SELECT
    c.id_cliente,
    c.nome_cliente,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_cliente c
    ON f.chave_cliente = c.chave_cliente
GROUP BY c.id_cliente, c.nome_cliente
ORDER BY faturamento DESC
LIMIT 10;


-- 8. Faturamento por território
SELECT
    t.nome_territorio,
    t.grupo_territorio,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_territorio t
    ON f.chave_territorio = t.chave_territorio
GROUP BY t.nome_territorio, t.grupo_territorio
ORDER BY faturamento DESC;


-- 9. Descontos concedidos por promoção
SELECT
    p.descricao,
    p.tipo_promocao,
    ROUND(SUM(f.valor_desconto), 2) AS total_descontos,
    ROUND(SUM(f.total_linha), 2) AS faturamento
FROM dw.fato_vendas f
JOIN dw.dim_promocao p
    ON f.chave_promocao = p.chave_promocao
GROUP BY p.descricao, p.tipo_promocao
ORDER BY total_descontos DESC;


-- 10. Vendas por método de envio
SELECT
    m.nome AS metodo_envio,
    COUNT(DISTINCT f.numero_pedido_venda) AS total_pedidos,
    ROUND(SUM(f.total_linha), 2) AS faturamento,
    ROUND(SUM(f.frete), 2) AS total_frete
FROM dw.fato_vendas f
JOIN dw.dim_metodo_envio m
    ON f.chave_metodo_envio = m.chave_metodo_envio
GROUP BY m.nome
ORDER BY faturamento DESC;