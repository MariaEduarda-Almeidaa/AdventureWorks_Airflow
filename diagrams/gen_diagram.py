import os
import graphviz

g = graphviz.Digraph("esquema_estrela", format="png")
g.attr(rankdir="TB", bgcolor="white", fontname="Helvetica", splines="ortho", nodesep="0.55", ranksep="0.75", concentrate="false", pad="0.25", labelloc="b", label="Cardinalidade: cada dimensão se relaciona com a FATO_VENDAS em 1:N (uma linha da dimensão para várias linhas da fato).\nA DIM_DATA possui três papéis: data do pedido, data do envio e data de vencimento.", fontsize="11")
g.attr("node", shape="plaintext", fontname="Helvetica")
g.attr("edge", color="#666666", penwidth="1.1", fontname="Helvetica", fontsize="9", arrowhead="none", labeldistance="1.5", labelfontcolor="#444444")
COR_FATO="#003B53"; COR_DIMENSAO="#93BB25"

def tabela_fato(nome,titulo,colunas):
    linhas="".join(f'<TR><TD PORT="{p}" ALIGN="LEFT"><FONT POINT-SIZE="10">{c}</FONT></TD></TR>' for c,p in colunas)
    label=f'''< <TABLE BORDER="1" CELLBORDER="0" CELLSPACING="0" CELLPADDING="5" BGCOLOR="white" COLOR="{COR_FATO}"><TR><TD BGCOLOR="{COR_FATO}"><FONT COLOR="white" POINT-SIZE="13"><B>{titulo}</B></FONT></TD></TR>{linhas}</TABLE> >'''
    g.node(nome,label=label)
def tabela_dimensao(nome,titulo,colunas):
    linhas="".join(f'<TR><TD ALIGN="LEFT"><FONT POINT-SIZE="10">{c}</FONT></TD></TR>' for c in colunas)
    label=f'''< <TABLE BORDER="1" CELLBORDER="0" CELLSPACING="0" CELLPADDING="5" BGCOLOR="white" COLOR="{COR_DIMENSAO}"><TR><TD BGCOLOR="{COR_DIMENSAO}"><FONT COLOR="white" POINT-SIZE="13"><B>{titulo}</B></FONT></TD></TR>{linhas}</TABLE> >'''
    g.node(nome,label=label)

tabela_fato("fato_vendas","FATO_VENDAS",[("PK chave_venda","pk"),("FK chave_data_pedido","data_pedido"),("FK chave_data_envio","data_envio"),("FK chave_data_vencimento","data_vencimento"),("FK chave_cliente","cliente"),("FK chave_produto","produto"),("FK chave_vendedor","vendedor"),("FK chave_territorio","territorio"),("FK chave_promocao","promocao"),("FK chave_metodo_envio","metodo_envio"),("numero_pedido_venda","pedido"),("numero_linha_pedido","linha"),("id_detalhe_pedido","id_detalhe"),("quantidade_pedido","quantidade"),("preco_unitario","preco"),("desconto_preco_unitario","desconto_unitario"),("valor_desconto","valor_desconto"),("total_linha","total_linha"),("custo_padrao","custo"),("valor_imposto","imposto"),("frete","frete"),("data_modificacao_origem","modificacao"),("marca_tempo_carregamento","carga")])
tabela_dimensao("dim_data","DIM_DATA (SCD0)",["PK chave_data","data_completa","dia_mes","nome_dia","dia_semana","numero_mes","nome_mes","trimestre","ano","eh_fim_de_semana","ano_fiscal","trimestre_fiscal"])
tabela_dimensao("dim_cliente","DIM_CLIENTE (SCD2)",["PK chave_cliente","id_cliente (BK)","nome_cliente","tipo_cliente","cidade","estado_provincia","pais_regiao","codigo_postal","data_efetiva","data_fim","eh_vigente","hash_linha"])
tabela_dimensao("dim_produto","DIM_PRODUTO (SCD2)",["PK chave_produto","id_produto (BK)","nome_produto","numero_produto","cor","tamanho","nome_subcategoria","nome_categoria","custo_padrao","preco_tabela","data_efetiva","data_fim","eh_vigente","hash_linha"])
tabela_dimensao("dim_vendedor","DIM_VENDEDOR (SCD2)",["PK chave_vendedor","id_funcionario (BK)","nome_completo","cargo","data_efetiva","data_fim","eh_vigente","hash_linha"])
tabela_dimensao("dim_territorio","DIM_TERRITORIO (SCD1)",["PK chave_territorio","id_territorio (BK)","nome_territorio","codigo_pais_regiao","grupo_territorio"])
tabela_dimensao("dim_promocao","DIM_PROMOCAO (SCD1)",["PK chave_promocao","id_oferta_especial (BK)","descricao","percentual_desconto","tipo_promocao","categoria_promocao","data_inicio","data_fim"])
tabela_dimensao("dim_metodo_envio","DIM_METODO_ENVIO (SCD1)",["PK chave_metodo_envio","id_metodo_envio (BK)","nome","base_envio","taxa_envio"])

def relacao(dim,porta,papel=None):
    # A porta conecta a dimensão diretamente à FK correspondente na tabela fato.
    g.edge(dim,"fato_vendas")
relacao("dim_data","data_pedido","Pedido")
relacao("dim_data","data_envio","Envio")
relacao("dim_data","data_vencimento","Vencimento")
for dim,porta in [("dim_cliente","cliente"),("dim_produto","produto"),("dim_vendedor","vendedor"),("dim_territorio","territorio"),("dim_promocao","promocao"),("dim_metodo_envio","metodo_envio")]: relacao(dim,porta)
with g.subgraph() as s:
    s.attr(rank="same")
    for d in ["dim_data","dim_cliente","dim_produto","dim_vendedor","dim_territorio","dim_promocao","dim_metodo_envio"]: s.node(d)
out="/mnt/data/star_schema_atualizado"
g.render(out,format="png",cleanup=True)
print(out+".png")
