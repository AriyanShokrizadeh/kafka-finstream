"""Build the Assignment 4 technical report from verified project results."""

import json
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.shared import Cm, Pt
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from PIL import Image, ImageDraw, ImageFont


ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "docs" / "technical-report-annotated.docx"
RESULTS = ROOT / "results"
FIGURES = ROOT / "docs" / "figures"


def figure(doc, name, boxes, arrows, caption):
    """Draw a monochrome technical diagram and add it to the report."""
    FIGURES.mkdir(parents=True, exist_ok=True)
    image = Image.new("RGB", (1400, 420), "white")
    draw = ImageDraw.Draw(image)
    font = ImageFont.truetype("arial.ttf", 24)
    for label, (x, y, w, h), _color in boxes:
        draw.rectangle((x, y, x + w, y + h), fill="white", outline="black", width=3)
        lines = label.split("\n")
        for i, line in enumerate(lines):
            bounds = draw.textbbox((0, 0), line, font=font)
            draw.text((x + (w - bounds[2]) / 2, y + (h - len(lines) * 31) / 2 + i * 31), line, fill="black", font=font)
    for (x1, y1), (x2, y2) in arrows:
        draw.line((x1, y1, x2, y2), fill="black", width=3)
        draw.polygon(((x2, y2), (x2 - 13, y2 - 8), (x2 - 13, y2 + 8)), fill="black")
    path = FIGURES / f"{name}.png"
    image.save(path)
    paragraph = doc.add_paragraph()
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    paragraph.add_run().add_picture(str(path), width=Cm(16.5))
    caption_paragraph = add_text(doc, caption, "Caption")
    caption_paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER


def add_page_number(section):
    paragraph = section.footer.paragraphs[0]
    paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
    field = OxmlElement("w:fldSimple")
    field.set(qn("w:instr"), "PAGE")
    paragraph._p.append(field)


def add_text(doc, text, style=None):
    paragraph = doc.add_paragraph(style=style)
    paragraph.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    paragraph.add_run(text)
    return paragraph


def add_section(doc, title, body):
    add_text(doc, title, "Heading 1")
    for paragraph in body:
        add_text(doc, paragraph)


def add_table(doc, headers, rows):
    table = doc.add_table(rows=1, cols=len(headers))
    table.style = "Table Grid"
    for cell, value in zip(table.rows[0].cells, headers):
        cell.text = value
    for row in rows:
        for cell, value in zip(table.add_row().cells, row):
            cell.text = str(value)
    return table


def add_code(doc, code, caption):
    paragraph = doc.add_paragraph()
    paragraph.paragraph_format.space_after = Pt(3)
    run = paragraph.add_run(code)
    run.font.name = "Consolas"
    run.font.size = Pt(8)
    add_text(doc, caption, "Caption")


def load_results():
    return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(RESULTS.glob("0[1-6]_*.json"))]


def main():
    results = load_results()
    if len(results) != 6:
        raise RuntimeError("Six experiment JSON reports are required")

    doc = Document()
    section = doc.sections[0]
    section.page_width = Cm(21)
    section.page_height = Cm(29.7)
    section.top_margin = section.bottom_margin = Cm(1.7)
    section.left_margin = section.right_margin = Cm(2)
    add_page_number(section)
    normal = doc.styles["Normal"]
    normal.font.name = "Arial"
    normal.font.size = Pt(9.5)
    normal.paragraph_format.space_after = Pt(5)

    for _ in range(5):
        doc.add_paragraph()
    title = add_text(doc, "گزارش فنی پروژه چهارم", "Title")
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    subtitle = add_text(doc, "Real-Time Financial Event Processing with Apache Kafka on Kubernetes", "Subtitle")
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    author = add_text(doc, "آریان شکری‌زاده | درس سیستم‌های توزیع‌شده")
    author.alignment = WD_ALIGN_PARAGRAPH.CENTER
    doc.add_page_break()

    add_section(doc, "۱. هدف و معماری", [
        "هدف، پردازش رویدادهای تراکنش مالی در زمان نزدیک به واقعی با Kafka روی Minikube است. Producer رویداد را در Kafka منتشر می‌کند. دو سرویس مستقل Analytics و Fraud آن را در گروه‌های مصرف‌کننده جداگانه می‌خوانند و نتیجه را در PostgreSQL ثبت می‌کنند. Kafka لایه توزیع رویداد است و پایگاه داده مرجع تراکنش بانکی نیست.",
        "مسیر داده: Producer → financial.transactions → Analytics/Fraud → results در PostgreSQL. پیام نامعتبر از هر گروه به financial.dlq فرستاده می‌شود. app/events.py اعتبارسنجی، app/processing.py منطق دو پردازش، app/consumer.py خواندن و Commit، و app/database.py ذخیره و ساخت schema را بر عهده دارند.",
    ])
    figure(doc, "architecture", [
        ("Producer", (35, 155, 210, 90), "#DCEBFA"),
        ("Kafka\ntransactions", (340, 155, 245, 90), "#FCE9C5"),
        ("Analytics\ngroup", (675, 55, 215, 90), "#E2F2DD"),
        ("Fraud\ngroup", (675, 260, 215, 90), "#E2F2DD"),
        ("PostgreSQL\nresults", (1040, 155, 255, 90), "#E9E1F7"),
    ], [((245, 200), (340, 200)), ((585, 190), (675, 100)),
        ((585, 210), (675, 305)), ((890, 100), (1040, 185)),
        ((890, 305), (1040, 215))], "شکل ۱ — جریان اصلی داده و استقلال گروه‌های مصرف‌کننده")

    add_section(doc, "۲. Event Schema و اعتبارسنجی", [
        "رویداد JSON شامل event_id (UUID)، account_id، event_type، amount، currency، timestamp و sequence است. event_type یکی از deposit، withdrawal یا transfer است. amount عدد مثبت با حداکثر دو رقم اعشار و کمتر از 10^16 است. currency در پیاده‌سازی فعلی USD است. timestamp باید timezone داشته باشد و sequence عدد صحیح نامنفی باشد.",
        "Producer برای آزمایش‌ها با seed=42 داده قابل بازتولید می‌سازد و event_id را از run و شماره رویداد به‌صورت UUIDv5 تولید می‌کند. Consumer همچنین تطابق Kafka key با account_id را بررسی می‌کند. Analytics مقدار و نوع رویداد را ثبت می‌کند. Fraud تراکنش با مبلغ حداقل 10000 را suspicious علامت می‌زند. این یک قانون آزمایشی است، نه سامانه تشخیص تقلب عملیاتی.",
    ])

    add_section(doc, "۳. Topic، Partition، Key و Consumer Group", [
        "دو Topic با نام financial.transactions و financial.dlq ساخته می‌شوند. هر کدام سه Partition و replication factor برابر 1 دارند. ساخت Topic در Job مستقل انجام می‌شود و Init Container سرویس‌ها تا آماده‌شدن Topicها منتظر می‌ماند.",
        "کلید پیام تراکنش account_id است. بنابراین رویدادهای یک حساب به یک Partition می‌روند و ترتیب آن‌ها در همان Partition حفظ می‌شود. این طراحی ترتیب سراسری میان حساب‌های مختلف را تضمین نمی‌کند. گروه analytics دو Consumer و گروه fraud یک Consumer دارد. هر گروه تمام رویدادهای تراکنش را مستقل از گروه دیگر پردازش می‌کند.",
    ])
    figure(doc, "partitioning", [
        ("account_id key", (45, 155, 260, 90), "#DCEBFA"),
        ("Partition 0", (470, 35, 260, 75), "#FCE9C5"),
        ("Partition 1", (470, 170, 260, 75), "#FCE9C5"),
        ("Partition 2", (470, 305, 260, 75), "#FCE9C5"),
        ("Analytics\n2 members", (940, 70, 265, 90), "#E2F2DD"),
        ("Fraud\n1 member", (940, 245, 265, 90), "#E2F2DD"),
    ], [((305, 190), (470, 73)), ((305, 200), (470, 207)),
        ((305, 210), (470, 342)), ((730, 73), (940, 115)),
        ((730, 342), (940, 290))], "شکل ۲ — نگاشت کلید حساب به Partition و مصرف مستقل گروه‌ها")
    add_code(doc, 'producer.produce(\n    TOPIC,\n    key=event["account_id"],\n    value=value,\n    callback=on_delivery,\n)',
             "قطعه کد ۱ — انتخاب account_id به‌عنوان کلید پیام در app/producer.py. کلید ثابت، رویدادهای حساب را به یک Partition هدایت می‌کند.")

    add_section(doc, "۴. Offset، دوام، تکرار و DLQ", [
        "Producer از acks=all و enable.idempotence=true استفاده می‌کند و پیش از موفق اعلام‌کردن انتشار، تحویل پیام‌ها را بررسی می‌کند. Consumer، auto commit را غیرفعال کرده است. پس از ثبت موفق نتیجه در PostgreSQL، Offset پیام به‌صورت synchronous Commit می‌شود.",
        "اگر Consumer پس از ذخیره در دیتابیس و پیش از Commit از کار بیفتد، پیام دوباره خوانده می‌شود. کلید اصلی جدول results برابر (role, event_id) است و INSERT ... ON CONFLICT DO NOTHING از ثبت دوباره همان نتیجه جلوگیری می‌کند. این رفتار idempotent برای خروجی فعلی است و به معنای Exactly-Once سراسری بین Kafka و PostgreSQL نیست.",
        "خطای موقت اتصال دیتابیس حداکثر پنج بار با وقفه افزایشی retry می‌شود. پیام دارای ساختار نامعتبر همراه با دلیل، گروه Consumer و موقعیت Topic/Partition/Offset به DLQ فرستاده می‌شود. Offset آن فقط پس از تأیید تحویل DLQ Commit می‌شود. خطای پایدار دیتابیس باعث خروج Consumer و راه‌اندازی دوباره توسط Kubernetes می‌شود.",
    ])
    figure(doc, "processing", [
        ("Read event", (30, 160, 210, 85), "#DCEBFA"),
        ("Validate", (345, 160, 210, 85), "#FCE9C5"),
        ("Save / dedupe", (670, 45, 250, 85), "#E2F2DD"),
        ("DLQ confirm", (670, 285, 250, 85), "#F8DEDE"),
        ("Commit offset", (1050, 160, 275, 85), "#E9E1F7"),
    ], [((240, 202), (345, 202)), ((555, 190), (670, 87)),
        ((555, 215), (670, 327)), ((920, 87), (1050, 190)),
        ((920, 327), (1050, 215))], "شکل ۳ — ترتیب اعتبارسنجی، ذخیره یا DLQ و Commit")
    add_code(doc, "PRIMARY KEY (role, event_id)\n\nON CONFLICT (role, event_id) DO NOTHING",
             "قطعه کد ۲ — بخش‌های مرتبط از تعریف جدول و دستور INSERT در app/database.py. کلید مرکب، ثبت دوباره نتیجه یک رویداد در همان گروه را متوقف می‌کند.")

    add_section(doc, "۵. استقرار Kubernetes و مشاهده‌پذیری", [
        "Kafka و PostgreSQL هر کدام StatefulSet تک‌نمونه‌ای با PVC و Service داخلی دارند. Producer، Analytics و Fraud در Deployment اجرا می‌شوند. Job ساخت Topicها، ConfigMap تنظیمات Kafka و Secret اتصال دیتابیس را فراهم می‌کند. اسکریپت apply-k8s ابتدا آماده‌شدن StatefulSetها و Topicها و سپس Deploymentها و جدول results را بررسی می‌کند.",
        "Logهای Consumer رویدادهای Processed، Duplicate، DLQ و واگذاری Partition را نشان می‌دهند. Kafka Consumer Group وضعیت Offset و Lag را فراهم می‌کند. جدول results زمان انتشار و پردازش، Partition و Offset هر نتیجه را نگه می‌دارد. فایل‌های results/*.json شواهد کامل و results/*.md نسخه خوانای آزمایش‌ها هستند.",
    ])
    add_table(doc, ["Manifest", "نقش در استقرار"], [
        ("k8s/kafka.yaml", "Service داخلی، StatefulSet تک‌Broker و PVC دو گیگابایتی"),
        ("k8s/postgres.yaml", "Service، StatefulSet و PVC پایدار پایگاه داده"),
        ("k8s/apps.yaml", "Job ساخت Topic و Deploymentهای Producer، Analytics و Fraud"),
    ])
    add_code(doc,
             "kind: StatefulSet\nmetadata:\n  name: kafka\nspec:\n  replicas: 1\n  volumeClaimTemplates:\n    - metadata:\n        name: data",
             "قطعه پیکربندی ۳ — بخش‌های اصلی k8s/kafka.yaml؛ Kafka با هویت پایدار و PVC اجرا می‌شود.")
    add_code(doc,
             "kind: Deployment\nmetadata:\n  name: analytics\nspec:\n  replicas: 2\n  template:\n    spec:\n      initContainers:\n        - name: wait-for-topics",
             "قطعه پیکربندی ۴ — بخش‌های اصلی k8s/apps.yaml؛ دو نمونه Analytics پس از آماده‌شدن Topicها شروع می‌شوند.")
    add_text(doc, "در k8s/postgres.yaml، مسیر /var/lib/postgresql به PVC متصل است و readinessProbe با pg_isready آماده‌بودن دیتابیس را می‌سنجد. ConfigMap و Secret در زمان اجرای scripts/apply-k8s.ps1 از تنظیمات محیط ساخته می‌شوند. نمونه‌های بالا گزیده‌ای از Manifestهای واقعی‌اند؛ فایل‌های کامل در پوشه k8s قرار دارند.")

    add_section(doc, "۶. روش آزمایش و نتایج", [
        "محیط آزمایش Minikube با Kafka و PostgreSQL داخل Kubernetes است. هر سناریو با python -m demo.<scenario> جداگانه و همه سناریوها با python -m demo.run_all اجرا می‌شوند. هر اجرا 100 رویداد مشخص با seed=42 منتشر می‌کند. تأیید نتیجه بر اساس وضعیت Kafka و رکوردهای PostgreSQL انجام می‌شود.",
    ])

    descriptions = [
        "تقسیم سه Partition میان دو عضو analytics و رسیدن Lag به صفر",
        "حذف Pod هنگام انتشار، مشاهده واگذاری دوباره و ادامه پردازش",
        "انتشار دوباره همان رویدادها و ثابت‌ماندن تعداد نتایج یکتا",
        "بررسی قرارگیری و ترتیب 10 رویداد برای هر یک از 10 حساب",
        "انتشار رویداد نامعتبر و مشاهده آن در DLQ برای هر دو گروه",
        "بازنشانی Offset analytics، بازپردازش و ثابت‌ماندن نتایج یکتا",
    ]
    add_table(doc, ["سناریو", "شاهد و انتظار", "نتیجه", "مدت (s)"], [
        (r["scenario"], descriptions[i], r["status"], f'{r["seconds"]:.1f}')
        for i, r in enumerate(results)
    ])
    add_text(doc, "شواهد اختصاصی: آزمایش ۱ تقسیم 2+1 و Lag صفر؛ آزمایش ۲ واگذاری دوباره در 6.408 ثانیه؛ آزمایش ۳ تعداد یکتا 100→100؛ آزمایش ۴ ده حساب مرتب؛ آزمایش ۵ ثبت در DLQ برای analytics و fraud؛ آزمایش ۶ Replay با 100 نتیجه یکتا.")
    add_text(doc, "در آزمایش خرابی، انتشار با تأخیر 0.3 ثانیه بین پیام‌ها انجام شد و پس از پردازش چند رویداد یک Pod حذف شد. آزمایش تکرار، همان batch را دوباره منتشر کرد. آزمایش ترتیب، Partition و sequence هر حساب را از جدول results خواند. آزمایش DLQ یک پیام نامعتبر فرستاد و پیام‌های ثبت‌شده برای دو گروه را در Topic خطا جست‌وجو کرد. در آزمایش Offset، اعضای گروه analytics متوقف شدند، Offset هر Partition به ابتدای batch برگشت و سپس Consumerها دوباره فعال شدند.")
    observations = [
        "دو عضو گروه analytics در گزارش Kafka به‌ترتیب دو و یک Partition گرفته‌اند. CURRENT-OFFSET هر سه Partition با LOG-END-OFFSET برابر و Lag صفر است. این شاهد، مصرف موازی درون یک گروه را نشان می‌دهد.",
        f"Pod مصرف‌کننده هنگام انتشار حذف شد؛ پیش از حذف {results[1]['evidence']['processed_before_delete']} نتیجه ثبت شده بود. واگذاری جدید پس از {results[1]['evidence']['assignment_observed_seconds']} ثانیه در Log مشاهده شد و 100 نتیجه نهایی ثبت شد. این آزمایش توقف دائمی پردازش پس از خرابی یک Pod را رد می‌کند.",
        "همان شناسه‌های event_id دوباره منتشر شدند. Log هر دو گروه پیام Duplicate را ثبت کرد و تعداد نتایج analytics از 100 به 100 باقی ماند. بنابراین بازپخش در خروجی پایگاه داده اثر مالی تکراری ایجاد نکرد.",
        "برای 10 حساب، رکوردها بر اساس Offset مرتب و سپس Partition و sequence بررسی شدند. هر حساب در یک Partition ماند و sequenceهای 0 تا 9 به‌ترتیب مشاهده شدند. ترتیب بین حساب‌های مختلف در این آزمایش ادعا نمی‌شود.",
        "پیام فاقد schema معتبر در Topic اصلی منتشر شد. رکوردهای DLQ با همان شناسه آزمایش برای هر دو گروه analytics و fraud پیدا شدند؛ پردازش 100 پیام معتبر نیز کامل شد. این شاهد، جداسازی داده نامعتبر از جریان عادی را نشان می‌دهد.",
        "گروه analytics پس از توقف اعضا به وضعیت Empty رسید. Offset سه Partition به ابتدای batch بازنشانی شد و گروه دوباره شروع به مصرف کرد. مشاهده Log پیام Duplicate و باقی‌ماندن 100 نتیجه یکتا، بازپخش ایمن خروجی را تأیید می‌کند.",
    ]
    for index, observation in enumerate(observations, 1):
        add_text(doc, f"آزمایش {index} — {observation}")

    add_text(doc, "نمونه معیارهای ثبت‌شده", "Heading 2")
    add_table(doc, ["سناریو", "نقش", "رویداد", "Throughput/s", "Mean ms", "P95 ms"], [
        (r["scenario"].split("_")[0], role, m["count"], f'{m["events_per_second"]:.1f}',
         f'{m["mean_latency_ms"]:.1f}', f'{m["p95_latency_ms"]:.1f}')
        for r in results for role, m in r["metrics"].items()
    ])
    add_text(doc, "Throughput از تعداد نتایج تقسیم بر فاصله زمانی اولین تا آخرین processed_at همان اجرا محاسبه شده است. Latency اختلاف processed_at و emitted_at است. Duration زمان کل سناریو، شامل انتظارها و عملیات تزریق خرابی، است. این اعداد به بار پس‌زمینه و وضعیت Minikube وابسته‌اند و benchmark ظرفیت نهایی نیستند.")

    add_section(doc, "۷. محدودیت‌ها و جمع‌بندی", [
        "استقرار فعلی تک‌Broker است و replication factor برابر 1 دارد؛ در نتیجه خرابی دائمی Broker یا دیسک می‌تواند داده را از بین ببرد. آزمایش Bonus مربوط به کلاستر چند Broker و بازیابی Replica انجام نشده است. استفاده از Imageهای latest نیز بازتولید دقیق نسخه‌ها را دشوار می‌کند؛ برای تحویل عملیاتی باید digest یا tag ثابت و Registry مشخص استفاده شود.",
        "قاعدة Fraud ساده است و تأیید مانده حساب، تراکنش مرجع، رمزنگاری ارتباطات و تضمین Exactly-Once بین Kafka و دیتابیس در Scope این نمونه نیست. شش آزمایش الزامی روی خروجی ثبت‌شده PASS هستند. فایل‌های JSON در results شواهد دقیق هر اجرا را برای بازبینی مستقل نگه می‌دارند.",
    ])

    REPORT.parent.mkdir(exist_ok=True)
    doc.save(REPORT)
    print(REPORT)


if __name__ == "__main__":
    main()
