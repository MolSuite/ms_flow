# Lectura y escritura de estructuras PDB

Corpus local de 1.111 archivos de un solo modelo. Cada fila es un modelo completo. El corpus suma 671.694.597 bytes, con una mediana de 405.567 bytes por archivo, p95 de 1.604.407 y máximo de 6.196.338. El benchmark genera salidas temporales con el `Appender` IPC y compara con `PayloadStore` usando zstd. En cada una de tres repeticiones valida igualdad de bytes en 80 aperturas aleatorias y recorre todas las filas. La apertura puntual mide acceso a bytes de Python con el índice IPC ya cargado, sin parsear el PDB ni dibujar estructuras. En el recorrido, IPC entrega lotes Arrow y `PayloadStore` entrega bytes de Python. La columna de disco suma contenedor e índice para IPC. Para los volúmenes incluye los `.vol`.

| Perfil | Shards | Apertura p95 | Escritura de todo | Lectura de todo | Disco |
|---|---:|---:|---:|---:|---:|
| Volúmenes actuales | | 1,49 ms | 2,97 s | 0,84 s | 163,24 MB |
| IPC, 1 fila | 1.111 | 2,11 ms | 3,38 s | 0,72 s | 164,10 MB |
| IPC, hasta 4 filas o 2 MiB | 410 | 2,17 ms | 3,14 s | 0,69 s | 162,10 MB |
| IPC, hasta 8 filas o 2 MiB | 382 | 2,27 ms | 3,06 s | 0,69 s | 161,91 MB |
| IPC, hasta 32 filas sin límite de bytes | 35 | 27,77 ms | | | |
| IPC, hasta 256 filas sin límite de bytes | 5 | 229,85 ms | | | |

Las cifras de la tabla son medianas de tres repeticiones. El perfil de 4 filas o 2 MiB promedió 2,71 filas por shard al agrupar el corpus. La estructura más grande ocupa un shard por sí sola. Si el escritor guarda un lote por archivo, estos 1.111 archivos generan 1.111 shards, que caben en un solo contenedor con los límites actuales. La mezcla de archivos solo se usa para medir el coste de agrupación.

Con los 222 PDB más pequeños, el perfil de 32 filas o 4 MiB produjo 12 shards y un p95 de 4,57 ms. Elevar el tope a 64 produjo 11 shards, con 39 filas en el mayor. El perfil de 128 quedó igual en número y tamaño máximo. La muestra se eligió por tamaño en bytes y queda pendiente medir una biblioteca específica de péptidos.

Consultar los 1.111 nombres e identificadores en un IPC ligero tardó aproximadamente 0,15 ms p95. Proyectar las mismas columnas desde el contenedor de estructuras costó alrededor de 90 ms para el perfil de 4 filas o 2 MiB. La lectura IPC verifica los bytes del bloque aunque se proyecten menos columnas.

```bash
PYTHONPATH=src python benchmarks/bench_structure_shards.py \
  /home/mario/Documents/amdockvs_tests/proteins --points 80
PYTHONPATH=src python benchmarks/bench_structure_shards.py \
  /home/mario/Documents/amdockvs_tests/proteins --points 80 --config 4:1 4:2 8:2
```

[Barrido de tamaños](structure_shards.jsonl) · [Perfiles de apertura interactiva](structure_shards_interactive.jsonl)
