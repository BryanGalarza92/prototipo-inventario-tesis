import csv

rows = list(csv.DictReader(open('log_transacciones.csv')))
campos = list(rows[0].keys())
rows_limpios = [r for r in rows if r.get('estado_red') != 'INESTABLE_30']

with open('log_transacciones.csv', 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=campos)
    writer.writeheader()
    writer.writerows(rows_limpios)

print('Registros restantes:', len(rows_limpios))
print('Escenarios:', set(r.get('estado_red') for r in rows_limpios))
