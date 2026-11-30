# GUÍA COMPLETA: Ejecutar el Pipeline Spark Streaming

## Paso 1: Verificar que Docker Compose está corriendo

```powershell
cd C:\Users\leotr\Proyecto_Final

# Ver estado de contenedores
docker ps

# Si NO están corriendo, iniciar:
docker-compose -f docker-compose.streaming.yml up -d
```

**Esperado:** 3 contenedores activos:
- `proyecto_final-kafka-1` (Kafka)
- `proyecto_final-zookeeper-1` (Zookeeper)
- `proyecto_final-mongo-1` (MongoDB)

---

## Paso 2: TERMINAL A - Ejecutar el CONSUMER (Spark Streaming)

```powershell
cd C:\Users\leotr\Proyecto_Final
python .\consumer_spark_mongo.py --limit 500
```

**Esperado:**
```
Spark Session initialized!
Reading from Kafka topic 'music-events' at localhost:9092...
Streaming query started. Press Ctrl+C to stop...
Batch 0: No data to process
Batch 1: Processing XXX aggregated records
Batch 1: Successfully upserted to MongoDB
```

**DEJAR ESTA TERMINAL CORRIENDO** (no cerrar)

---

## Paso 3: TERMINAL B - Ejecutar el PRODUCER (Kafka)

```powershell
cd C:\Users\leotr\Proyecto_Final
python .\producer_kafka.py
```

**Esperado:**
```
Connecting to Kafka at localhost:9092...
Connected to Kafka!
Listing S3 files from s3://iteso-clase-14-carlos-2026/final-project/raw/...
Found 32 CSV files
Processing music_events_001.csv...
Publishing records...
Published XXXX records.
```

**Esta terminal se cerrará cuando termine de enviar todos los datos**

---

## Paso 4: Monitorear resultados en TERMINAL A

Vuelve a la Terminal A y verás:

```
Batch 1: Processing 398 aggregated records
Batch 2: Processing 1250 aggregated records
Batch 3: Processing 876 aggregated records
...
```

Continúa hasta que el Producer termine (Terminal B cierre).

---

## Paso 5: Verificar datos en MongoDB

Una vez que terminen ambos, verifica cuántos documentos se crearon:

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.countDocuments()"
```

**Esperado:** Un número > 0 (ej: 5000+)

---

## Paso 6: Ver TODOS los documentos

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.find({}).pretty()"
```

---

## Paso 7: Estadísticas completas

```powershell
Write-Host "=== TOTAL DE DOCUMENTOS ==="
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.countDocuments()"

Write-Host ""
Write-Host "=== TAMAÑO DE COLECCIÓN ==="
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.stats().size"
```

---

## Paso 8: Ver documentos de ejemplo (primeros 5)

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.find({}).limit(5).pretty()"
```

---

## Paso 9: Ver últimos 10 documentos procesados

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.find({}).sort({_id:-1}).limit(10).pretty()"
```

---

## Paso 10: Top 5 artistas con más reproducciones

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.aggregate([
    { \`\$group: { _id: '\`\$artist_name', total_plays: { \`\$sum: '\`\$total_plays' } } },
    { \`\$sort: { total_plays: -1 } },
    { \`\$limit: 5 }
  ]).pretty()"
```

---

## Paso 11: Estadísticas globales de streaming

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.aggregate([
    { \`\$group: {
        _id: null,
        total_plays: { \`\$sum: '\`\$total_plays' },
        avg_unique_listeners: { \`\$avg: '\`\$unique_listeners' },
        avg_completion_rate: { \`\$avg: '\`\$completion_rate' },
        avg_skip_rate: { \`\$avg: '\`\$skip_rate' },
        max_plays_artist: { \`\$max: '\`\$total_plays' }
    }}
  ]).pretty()"
```

---

## Paso 12: (OPCIONAL) Ver un documento de ejemplo

```powershell
docker exec proyecto_final-mongo-1 mongosh --quiet `
  --username admin `
  --password change-me `
  --eval "db.getSiblingDB('music_streaming').streaming_aggregations.findOne()"
```

---

## NOTAS IMPORTANTES

1. **El Consumer DEBE estar corriendo ANTES que el Producer**
   - Consumer = lee de Kafka
   - Producer = envía a Kafka
   - Si inician al revés, el Consumer no ve los datos

2. **No cerrar la Terminal del Consumer**
   - El streaming continúa procesando
   - Cierra con Ctrl+C cuando termines

3. **Si hay errores:**
   - Limpiar checkpoints: `Remove-Item "C:\Users\leotr\AppData\Local\Temp\temporary-*" -Recurse -Force`
   - Reiniciar desde Paso 1

4. **Tiempo estimado:**
   - Inicialización Spark: ~30 segundos
   - Producer con 32 archivos: ~5-10 minutos
   - Procesamiento completo: 10-15 minutos
