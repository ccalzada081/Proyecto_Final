from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import (
    HRFlowable,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)


ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "Proyecto_Final_Parte_II.pdf"


styles = getSampleStyleSheet()
styles.add(ParagraphStyle(
    name="TitleLarge",
    parent=styles["Title"],
    fontName="Helvetica-Bold",
    fontSize=20,
    leading=24,
    alignment=TA_CENTER,
    textColor=colors.HexColor("#17365D"),
))
styles.add(ParagraphStyle(
    name="SectionTitle",
    parent=styles["Heading1"],
    fontName="Helvetica-Bold",
    fontSize=16,
    leading=20,
    textColor=colors.HexColor("#17365D"),
    spaceBefore=8,
    spaceAfter=8,
))
styles.add(ParagraphStyle(
    name="SubSection",
    parent=styles["Heading2"],
    fontName="Helvetica-Bold",
    fontSize=12,
    leading=15,
    textColor=colors.HexColor("#365F91"),
    spaceBefore=7,
    spaceAfter=5,
))


def p(text, style="BodyText"):
    return Paragraph(text, styles[style])


def bullet(text):
    return Paragraph("&#8226; " + text, styles["BodyText"])


def code_block(path, max_lines=None):
    text = (ROOT / path).read_text(encoding="utf-8")
    if max_lines:
        text = "\n".join(text.splitlines()[:max_lines])
    return Preformatted(text, styles["Code"], maxLineLength=95)


def footer(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 8)
    canvas.setFillColor(colors.grey)
    canvas.drawString(
        0.65 * inch,
        0.45 * inch,
        "ITESO - Procesamiento de Datos Masivos | Final Project - Part II",
    )
    canvas.drawRightString(
        7.85 * inch,
        0.45 * inch,
        f"Page {doc.page}",
    )
    canvas.restoreState()


def architecture_table():
    data = [
        [p("<b>Part I CSV Dataset</b>", "BodyText"),
         p("<b>Kafka Producer</b>", "BodyText"),
         p("<b>Kafka Topic</b>", "BodyText"),
         p("<b>Spark Structured Streaming</b>", "BodyText"),
         p("<b>MongoDB</b>", "BodyText")],
        [p("music_events_*.csv<br/>JSON-compatible schema", "BodyText"),
         p("Reads CSVs<br/>Publishes JSON events", "BodyText"),
         p("music-events<br/>listen_id key", "BodyText"),
         p("readStream<br/>clean/enrich/window/aggregate", "BodyText"),
         p("artist_metrics<br/>foreachBatch upsert", "BodyText")],
    ]
    table = Table(data, colWidths=[1.28*inch]*5, rowHeights=[0.55*inch, 0.75*inch])
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2F3")),
        ("TEXTCOLOR", (0, 0), (-1, -1), colors.black),
        ("GRID", (0, 0), (-1, -1), 0.75, colors.HexColor("#7F8C8D")),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ALIGN", (0, 0), (-1, -1), "CENTER"),
        ("LEFTPADDING", (0, 0), (-1, -1), 5),
        ("RIGHTPADDING", (0, 0), (-1, -1), 5),
    ]))
    return table


def evidence_box(title, instruction):
    table = Table([[
        p(f"<b>{title}</b><br/><font color='#666666'>{instruction}</font>", "BodyText")
    ]], colWidths=[6.9*inch], rowHeights=[1.15*inch])
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#F2F2F2")),
        ("BOX", (0, 0), (-1, -1), 1, colors.HexColor("#A6A6A6")),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ALIGN", (0, 0), (-1, -1), "CENTER"),
    ]))
    return table


doc = SimpleDocTemplate(
    str(OUTPUT),
    pagesize=letter,
    rightMargin=0.55 * inch,
    leftMargin=0.55 * inch,
    topMargin=0.55 * inch,
    bottomMargin=0.65 * inch,
    title="Proyecto Final - Structured Streaming",
)

story = []

# Cover
story.append(Spacer(1, 1.25 * inch))
story.append(p("ITESO - Procesamiento de Datos Masivos", "Heading2"))
story.append(Spacer(1, 0.25 * inch))
story.append(p("Final Project - Part II", "TitleLarge"))
story.append(p("Structured Streaming with PySpark", "TitleLarge"))
story.append(Spacer(1, 0.35 * inch))
story.append(HRFlowable(width="100%", thickness=2, color=colors.HexColor("#17365D")))
story.append(Spacer(1, 0.35 * inch))

team = Table([
    [p("<b>Team member</b>", "BodyText"), p("<b>Student ID</b>", "BodyText")],
    [p("Leon Rivera", "BodyText"), p("742262", "BodyText")],
    [p("Carlos Calzada", "BodyText"), p("123456", "BodyText")],
], colWidths=[4.2*inch, 1.8*inch])
team.setStyle(TableStyle([
    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2F3")),
    ("GRID", (0, 0), (-1, -1), 0.75, colors.grey),
    ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
    ("PADDING", (0, 0), (-1, -1), 8),
]))
story.append(team)
story.append(Spacer(1, 0.55 * inch))
story.append(p("<b>Selected persistence technology:</b> MongoDB"))
story.append(Spacer(1, 0.3 * inch))
story.append(p("Submission date: 29 November 2026"))

# 1 Introduction
story.append(PageBreak())
story.append(p("1. Introduction", "SectionTitle"))
story.append(p(
    "This project streams the synthetic music listening events generated for Final Project "
    "Part I. Each source record represents one listening event and is emitted as a JSON "
    "message with the same field names and data types used by the batch dataset."
))
story.append(p("Architecture", "SubSection"))
story.append(architecture_table())
story.append(Spacer(1, 0.12 * inch))
story.append(p(
    "<b>Flow:</b> the producer reads partitioned Part I CSV files, serializes each row to "
    "JSON, and publishes it to the <font name='Courier'>music-events</font> Kafka topic. "
    "PySpark consumes the topic through <font name='Courier'>readStream</font>, applies "
    "cleaning and derived columns, computes ten-minute sliding metrics, and performs "
    "idempotent upserts in MongoDB through <font name='Courier'>foreachBatch</font>."
))
story.append(p("Technology rationale", "SubSection"))
story.append(bullet(
    "<b>Kafka:</b> provides a durable, partitioned, replayable event stream and decouples "
    "the producer from the consumer."
))
story.append(bullet(
    "<b>PySpark Structured Streaming:</b> provides event-time windows, watermarks, "
    "checkpointing, micro-batch processing, and the same transformations used in Part I."
))
story.append(bullet(
    "<b>MongoDB:</b> is selected instead of Neo4j because the output is a document-oriented "
    "streaming aggregate keyed by event window and dimensions. MongoDB supports atomic "
    "upserts, compound indexes, schema-flexible documents, and aggregation pipelines."
))
story.append(p("MongoDB collection schema", "SubSection"))
mongo_schema = [
    ["Field", "MongoDB type", "Purpose"],
    ["_id", "Document", "Compound identity: window_start, window_end, artist_id, platform"],
    ["window_start", "String (ISO 8601)", "Start of event-time window"],
    ["window_end", "String (ISO 8601)", "End of event-time window"],
    ["artist_id", "String", "Artist dimension"],
    ["platform", "String", "Streaming platform dimension"],
    ["total_listens", "Int64", "Number of records in the window"],
    ["unique_users", "Int64", "Distinct users in the window"],
    ["completion_rate", "Double", "Percentage with >=80% listening"],
]
table = Table([[p(x, "BodyText") for x in row] for row in mongo_schema], colWidths=[1.55*inch, 1.55*inch, 3.65*inch])
table.setStyle(TableStyle([
    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2F3")),
    ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
    ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ("PADDING", (0, 0), (-1, -1), 5),
]))
story.append(table)

# 2 Producer
story.append(PageBreak())
story.append(p("2. Producer Application", "SectionTitle"))
story.append(p(
    "The producer is implemented in <font name='Courier'>producer_kafka.py</font>. It "
    "loads all <font name='Courier'>music_events_*.csv</font> files by default, converts "
    "numeric fields to integers, serializes skipped as a boolean, and uses listen_id as "
    "the Kafka key. Kafka acknowledgments are all-replica acknowledgments and retries "
    "are enabled for delivery reliability."
))
story.append(p("Configuration and execution", "SubSection"))
story.append(Preformatted(
    "python producer_kafka.py "
    '--input "C:\\ITESO\\ProyectoFinal\\dataset_music_2026" '
    "--topic music-events --limit 10000 --delay 0.01",
    styles["Code"],
))
story.append(Spacer(1, 0.12 * inch))
story.append(p(
    "KAFKA_BOOTSTRAP_SERVERS and KAFKA_TOPIC environment variables override the "
    "localhost defaults. The --limit option supports demonstrations and the --loop "
    "option repeats the source for a continuous live stream."
))
story.append(p("Kafka record example", "SubSection"))
story.append(Preformatted(
    '{\n'
    '  "listen_id": "L0001000000000001",\n'
    '  "user_id": "USR00001234",\n'
    '  "track_id": "TRK0000123",\n'
    '  "artist_id": "ART001",\n'
    '  "platform": "Spotify",\n'
    '  "duration_seconds": 240,\n'
    '  "listened_seconds": 196,\n'
    '  "skipped": false,\n'
    '  "event_timestamp": "2026-11-29 18:20:10"\n'
    '}',
    styles["Code"],
))
story.append(p("Implementation excerpt", "SubSection"))
story.append(code_block("producer_kafka.py", 90))
story.append(p(
    "<b>Pull Request:</b> Add after branch has been pushed and the GitHub PR is created.",
))

# 3 Consumer
story.append(PageBreak())
story.append(p("3. Consumer Application", "SectionTitle"))
story.append(p(
    "The consumer is implemented in <font name='Courier'>consumer_spark_mongo.py</font>. "
    "It reads Kafka continuously with <font name='Courier'>readStream.format(\"kafka\")</font>, "
    "parses JSON with an explicit StructType, and applies cleaning and transformations."
))
story.append(p("Streaming transformations", "SubSection"))
story.append(bullet("JSON parsing from the Kafka value column using the 21-field event schema."))
story.append(bullet("Data cleaning: positive duration, non-negative listening time, listened time not above duration, valid timestamp."))
story.append(bullet("Deduplication by listen_id while handling repeated events."))
story.append(bullet("Column derivation: listened_percentage and completed_listen."))
story.append(bullet("Event-time watermark of ten minutes and ten-minute windows with five-minute slide."))
story.append(bullet("Aggregation: listen count, unique users, average listened percentage, completion rate, and skip rate."))
story.append(p("Core consumer configuration", "SubSection"))
story.append(Preformatted(
    ".readStream\n"
    "  .format(\"kafka\")\n"
    "  .option(\"kafka.bootstrap.servers\", kafka_bootstrap)\n"
    "  .option(\"subscribe\", kafka_topic)\n"
    "  .option(\"startingOffsets\", \"earliest\")\n"
    "  .load()\n",
    styles["Code"],
))
story.append(Spacer(1, 0.12 * inch))
story.append(Preformatted(
    "metrics.writeStream\n"
    "  .foreachBatch(save_metrics_batch)\n"
    "  .outputMode(\"update\")\n"
    "  .trigger(processingTime=\"10 seconds\")\n"
    "  .option(\"checkpointLocation\", \"./checkpoints/music_stream\")\n"
    "  .start()\n",
    styles["Code"],
))
story.append(p("Spark submission", "SubSection"))
story.append(Preformatted(
    "spark-submit "
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 "
    "consumer_spark_mongo.py",
    styles["Code"],
))
story.append(p("Spark connector and checkpoint behavior", "SubSection"))
story.append(p(
    "The Kafka package is passed with spark-submit. The checkpoint directory records "
    "Kafka offsets and streaming state, permitting recovery from the last micro-batch "
    "after a restart. Mongo writes use a compound document _id and upsert operations "
    "to prevent duplicate windows."
))

# 4 Persistence
story.append(PageBreak())
story.append(p("4. Data Persistence", "SectionTitle"))
story.append(p("MongoDB write concern", "SubSection"))
story.append(p(
    "The local demonstration writes to MongoDB replica set-enabled environments with "
    "<font name='Courier'>w='majority'</font>, and journal acknowledgement is left "
    "enabled by the server. For the Docker-only demo, write concern defaults to "
    "<font name='Courier'>w=1</font> because a single-node instance cannot satisfy "
    "majority. The _id compound identity and foreachBatch bulk operations make updates "
    "idempotent."
))
story.append(p("Collection configuration", "SubSection"))
story.append(Preformatted(
    "Database: music_streaming\n"
    "Collection: artist_metrics\n"
    "Index: { window_start: 1, window_end: 1, artist_id: 1, platform: 1 }\n"
    "Write mode: UpdateOne(..., upsert=True)\n",
    styles["Code"],
))
story.append(p("Credential management", "SubSection"))
story.append(p(
    "MongoDB credentials are read from MONGO_URI and never appear in source code or "
    "the GitHub repository. The Docker Compose file contains a change-me development "
    "password only. Production deployments must replace it and rotate the credential."
))
story.append(p("Aggregation pipeline validation", "SubSection"))
story.append(Preformatted(
    "db.artist_metrics.aggregate([\n"
    '  { "$sort": { "total_listens": -1 } },\n'
    '  { "$limit": 10 },\n'
    '  { "$project": {\n'
    '      _id: 0, window_start: 1, artist_name: 1,\n'
    '      platform: 1, total_listens: 1,\n'
    '      unique_users: 1, completion_rate: 1\n'
    "  } }\n"
    "])\n",
    styles["Code"],
))
story.append(Spacer(1, 0.12 * inch))
story.append(p("Live persistence evidence", "SubSection"))
story.append(evidence_box(
    "MONGODB UI OR QUERY SCREENSHOT",
    "Insert the screenshot taken during the live demo. Show at least one persisted "
    "document and the aggregation result.",
))

# 5 Presentation
story.append(PageBreak())
story.append(p("5. Presentation", "SectionTitle"))
story.append(p("Live demonstration agenda", "SubSection"))
agenda = [
    ["Step", "Demonstration", "Expected result"],
    ["1", "Start Kafka and MongoDB", "Both services become ready"],
    ["2", "Execute producer", "JSON messages are published"],
    ["3", "Execute consumer", "Spark reads the topic continuously"],
    ["4", "Run MongoDB aggregation", "New windowed documents are visible"],
    ["5", "Repeat a batch", "Upsert identity prevents duplicates"],
]
table = Table([[p(x, "BodyText") for x in row] for row in agenda], colWidths=[0.55*inch, 2.55*inch, 3.55*inch])
table.setStyle(TableStyle([
    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#D9E2F3")),
    ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
    ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ("PADDING", (0, 0), (-1, -1), 6),
]))
story.append(table)
story.append(Spacer(1, 0.15 * inch))
story.append(p("Required live evidence", "SubSection"))
story.append(evidence_box(
    "PRODUCER TERMINAL",
    "Capture Published N records and the active producer command.",
))
story.append(Spacer(1, 0.12 * inch))
story.append(evidence_box(
    "SPARK CONSOLE",
    "Capture the streaming query name, micro-batch progression, and no fatal errors.",
))
story.append(Spacer(1, 0.12 * inch))
story.append(evidence_box(
    "MONGODB COMPASS / QUERY RESULT",
    "Capture newly consumed records and the aggregation pipeline result.",
))

story.append(PageBreak())
story.append(p("Code and Submission Links", "SectionTitle"))
story.append(p("Repository files", "SubSection"))
story.append(bullet("<font name='Courier'>producer_kafka.py</font> — Kafka producer"))
story.append(bullet("<font name='Courier'>consumer_spark_mongo.py</font> — PySpark Structured Streaming consumer"))
story.append(bullet("<font name='Courier'>docker-compose.streaming.yml</font> — Kafka, Zookeeper, and MongoDB infrastructure"))
story.append(bullet("<font name='Courier'>requirements_streaming.txt</font> — Python producer dependencies"))
story.append(bullet("<font name='Courier'>README_PART2.md</font> — reproduction instructions"))
story.append(p("Pull Request", "SubSection"))
story.append(p(
    "<b>Pending:</b> create and attach the Pull Request URL to this PDF after pushing "
    "the Part II branch."
))
story.append(p("Final submission checklist", "SubSection"))
story.append(bullet("Producer and consumer source code included in the Pull Request"))
story.append(bullet("MongoDB connection credentials supplied securely at runtime"))
story.append(bullet("Producer and consumer executed simultaneously"))
story.append(bullet("MongoDB documents and aggregation result captured"))
story.append(bullet("PDF submitted through Canvas"))

doc.build(story, onFirstPage=footer, onLaterPages=footer)
print(OUTPUT)
