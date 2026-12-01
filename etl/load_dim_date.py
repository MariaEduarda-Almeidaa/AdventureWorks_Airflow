from datetime import date, timedelta

import pandas as pd

DIAS_SEMANA = ["Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
               "Sexta-feira", "Sábado", "Domingo"]
MESES = ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho",
         "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]


def fiscal_year_quarter(d: date):
    
    if d.month >= 7:
        fy = d.year + 1
        fq = ((d.month - 7) // 3) + 1
    else:
        fy = d.year
        fq = ((d.month + 5) // 3) + 1
    return fy, fq


def build_calendar(start: date, end: date) -> pd.DataFrame:
    rows = []
    d = start
    while d <= end:
        fy, fq = fiscal_year_quarter(d)
        rows.append({
            "chave_data": int(d.strftime("%Y%m%d")),
            "data_completa": d,
            "dia_mes": d.day,
            "nome_dia": DIAS_SEMANA[d.weekday()],
            "dia_semana": d.weekday() + 1,
            "numero_mes": d.month,
            "nome_mes": MESES[d.month - 1],
            "trimestre": (d.month - 1) // 3 + 1,
            "ano": d.year,
            "eh_fim_de_semana": d.weekday() >= 5,
            "ano_fiscal": fy,
            "trimestre_fiscal": fq,
        })
        d += timedelta(days=1)
    return pd.DataFrame(rows)

