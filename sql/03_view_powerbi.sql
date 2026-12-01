-- View de consumo analítico para o Power BI.
-- Mantém o Star Schema físico no PostgreSQL e entrega uma visão desnormalizada
-- de leitura para facilitar a criação dos visuais e medidas no Power BI.
CREATE OR REPLACE VIEW dw.vw_powerbi_vendas AS
SELECT
    f.chave_venda,
    f.id_detalhe_pedido,
    f.numero_pedido_venda,
    f.numero_linha_pedido,
    f.quantidade_pedido,
    f.preco_unitario,
    f.desconto_preco_unitario,
    f.valor_desconto,
    f.total_linha,
    f.custo_padrao,
    (f.custo_padrao * f.quantidade_pedido) AS custo_total_produtos,
    (f.total_linha - (f.custo_padrao * f.quantidade_pedido)) AS lucro_bruto_estimado,
    f.valor_imposto,
    f.frete,
    f.marca_tempo_carregamento,
    dp.data_completa AS data_pedido,
    dp.ano AS ano_pedido,
    dp.numero_mes AS mes_pedido,
    dp.nome_mes AS nome_mes_pedido,
    dp.trimestre AS trimestre_pedido,
    de.data_completa AS data_envio,
    dv.data_completa AS data_vencimento,
    c.id_cliente,
    c.nome_cliente,
    c.tipo_cliente,
    c.cidade AS cidade_cliente,
    c.estado_provincia,
    c.pais_regiao,
    p.id_produto,
    p.nome_produto,
    p.nome_subcategoria,
    p.nome_categoria,
    v.id_funcionario,
    v.nome_completo AS nome_vendedor,
    v.cargo AS cargo_vendedor,
    t.nome_territorio,
    t.grupo_territorio,
    pr.descricao AS promocao,
    pr.percentual_desconto AS percentual_promocao,
    me.nome AS metodo_envio,
    CASE
      WHEN de.data_completa IS NOT NULL AND dp.data_completa IS NOT NULL
      THEN (de.data_completa - dp.data_completa)
      ELSE NULL
    END AS prazo_envio_dias
FROM dw.fato_vendas f
LEFT JOIN dw.dim_data dp ON dp.chave_data = f.chave_data_pedido
LEFT JOIN dw.dim_data de ON de.chave_data = f.chave_data_envio
LEFT JOIN dw.dim_data dv ON dv.chave_data = f.chave_data_vencimento
LEFT JOIN dw.dim_cliente c ON c.chave_cliente = f.chave_cliente
LEFT JOIN dw.dim_produto p ON p.chave_produto = f.chave_produto
LEFT JOIN dw.dim_vendedor v ON v.chave_vendedor = f.chave_vendedor
LEFT JOIN dw.dim_territorio t ON t.chave_territorio = f.chave_territorio
LEFT JOIN dw.dim_promocao pr ON pr.chave_promocao = f.chave_promocao
LEFT JOIN dw.dim_metodo_envio me ON me.chave_metodo_envio = f.chave_metodo_envio;

COMMENT ON VIEW dw.vw_powerbi_vendas IS
'Visão de consumo do Power BI; o modelo físico permanece em Star Schema nas tabelas dw.';
