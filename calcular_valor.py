import csv

rows = list(csv.DictReader(open('log_transacciones_sincrono.csv')))
perdidas = [r for r in rows if r['estado_final'] == 'PERDIDA']
valor = sum(float(r['costo_unitario']) * int(r['cantidad']) for r in perdidas)

print('TX perdidas total:', len(perdidas))
print('Valor economico en riesgo USD:', round(valor, 2))

# Por escenario
for escenario in ['INESTABLE_30', 'INESTABLE_50']:
    p = [r for r in perdidas if r['estado_red'] == escenario]
    v = sum(float(r['costo_unitario']) * int(r['cantidad']) for r in p)
    print(f'{escenario}: {len(p)} TX perdidas - USD {round(v, 2)}')
