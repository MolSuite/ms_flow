# Prueba de una definición de colección para SQLite, IPC y Strata

El prototipo en `strata_collection_prototype.py` recibe una clase Pydantic y compila sus anotaciones una vez. En las pruebas, el constructor del modelo lanza una excepción si alguien intenta instanciarlo. Los tres modos reciben una tabla o lote Arrow y la misma declaración de campos y clave.

Las pruebas comprobaron que el lote 65.536 se conserva, que `int32` y `uint32` respetan sus límites, que se admite un entero nullable, que se rechazan columnas incompatibles o nulos en columnas obligatorias antes de escribir y que la colección conserva esquema y datos tras reabrir. SQLite puro crea una tabla de datos con la clave declarada. Strata guarda la definición en el catálogo y escribe los datos e índices en IPC. IPC independiente conserva el esquema fuera de SQLite.

El prototipo usa un solo contenedor por colección y confirma cada append de forma independiente. La clave se aplica como restricción en SQLite. El modo IPC guarda su declaración y deja la unicidad global al productor. El ensayo no incluye coordinación entre colecciones ni una migración del formato actual de AMDockVS.

## Ancho de lote

Tres rondas por ancho sobre copias de los cuatro índices del proyecto de 3.854.412 registros y 15.146 shards. Se conserva el resto de las columnas. Para probar un lote por fila se usaron los mismos conteos de origen y un segundo conjunto con lotes mezclados entre 1 y 100.000. En esos dos casos se escriben las columnas lote y ordinal en IPC, en shards de 256. La proyección lee solo el lote con caché caliente. El tamaño incluye el IPC de datos y su índice. Se compara cada perfil consigo mismo.

| Caso | Tamaño `int64` | Tamaño `int32` | Lectura `int64` | Lectura `int32` |
|---|---:|---:|---:|---:|
| Índice físico actual, lote por shard | 226.360 B | 226.448 B | 2,406 ms | 2,196 ms |
| IPC con lote por fila, lotes agrupados | 18.800.260 B | 18.682.252 B | 113,615 ms | 104,410 ms |
| IPC con lote por fila, lotes mezclados | 29.898.156 B | 29.679.956 B | 155,191 ms | 142,521 ms |

Con lote por fila, Arrow materializó 30.835.296 B en `int64` o 15.417.648 B en `int32` para esa columna. El archivo comprimido ahorró menos del 1 % en ambos perfiles. Con lote por shard, los tamaños comprimidos se diferenciaron en 88 B.

Recomendación. Mantener el campo del índice existente. Declarar explícitamente `int32` para una columna nueva de lote por fila cuando esté acotada al rango de AMDockVS. En esa disposición se obtienen el contrato de tipos y el ahorro de memoria sin depender del efecto de compresión.

## Reproducción

En `MSDD_312`, desde `ms_flow`.

```bash
PYTHONPATH=src python -m pytest -q benchmarks/test_strata_collection_prototype.py
PYTHONPATH=src python benchmarks/bench_strata_collection_width.py /ruta/proyecto/shards/source.*.arrows --repeat 3
```

[Resultados crudos](strata_collection_width.jsonl) · [API de prueba](../strata_collection_prototype.py)
