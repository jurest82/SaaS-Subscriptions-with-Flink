"""Draws docs/architecture.svg, the architecture diagram of DECISIONES.md.

Run it from the repository root: python docs/architecture.py
"""
import base64
from collections import namedtuple
from pathlib import Path
from xml.sax.saxutils import escape

HERE = Path(__file__).resolve().parent
ICONS = HERE / 'icons'
OUTPUT = HERE / 'architecture.svg'
WIDTH, HEIGHT = 1260, 800
FONT = "system-ui, -apple-system, 'Segoe UI', Roboto, sans-serif"
MONO = 'ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'
INK, MUTED, EDGE, PANEL = '#14181f', '#586070', '#cdd3dc', '#f6f7f9'
BLUE, NAVY, GREEN = '#2f6fe0', '#0e3d7e', '#0a8a2a'
SLATE, GRAY = '#586070', '#8a929c'
TITLE_TEXT = 'Arquitectura de la plataforma de membresías'
DESCRIPTION = (
    'El usuario entra por CloudFront a una sola máquina virtual de Amazon '
    'EC2 donde corren, como contenedores, el generador, Kafka con su Schema '
    'Registry, Flink, PostgreSQL, el backend y el verificador. El generador '
    'publica eventos en Kafka, Flink los procesa y publica los resultados; '
    'el backend muestra las métricas, controla el generador y Flink y cambia '
    'los precios, y el verificador guarda cada movimiento.')

Style = namedtuple('Style',
                   'size weight fill mono spacing',
                   defaults=(False, None))
Line = namedtuple('Line', 'color width dashed both', defaults=(False, False))

HEADING = Style(18, '700', INK)
TITLE = Style(17, '700', INK)
BODY = Style(13, '400', MUTED)
DARK = Style(13, '400', INK)
LABEL = Style(12.5, '700', INK)
NOTE = Style(12, '400', MUTED)
SECTION = Style(10.5, '700', MUTED, spacing='1.3')
TOPIC = Style(12, '600', INK, mono=True)

EVENTS = Line(BLUE, 2.25)
DASHBOARD = Line(NAVY, 2.25)
CHECK = Line(GREEN, 2.25)
UNREAD = Line(GRAY, 2.25)
LINK = Line(SLATE, 1.75)
LINK_BOTH = Line(SLATE, 1.75, both=True)
CONTROL = Line(GRAY, 1.75, dashed=True)
CONTROL_BOTH = Line(GRAY, 1.75, dashed=True, both=True)


class Drawing:
    """An SVG document built from boxes, texts and orthogonal arrows."""

    def __init__(self):
        self.parts = []

    def add(self, element):
        self.parts.append(element)

    def text(self, at, value, style=BODY, anchor='start'):
        family = MONO if style.mono else FONT
        spacing = (f' letter-spacing="{style.spacing}"'
                   if style.spacing else '')
        self.add(f'<text x="{at[0]}" y="{at[1]}" font-family="{family}" '
                 f'font-size="{style.size}" font-weight="{style.weight}" '
                 f'fill="{style.fill}" text-anchor="{anchor}"{spacing}>'
                 f'{escape(value)}</text>')

    def icon(self, name, at, size=36):
        data = base64.b64encode((ICONS / f'{name}.png').read_bytes()).decode()
        self.add(f'<image href="data:image/png;base64,{data}" x="{at[0]}" '
                 f'y="{at[1]}" width="{size}" height="{size}"/>')

    def rect(self, box, fill='#ffffff', frame=(EDGE, 1.25), radius=12):
        x, y, width, height = box
        self.add(f'<rect x="{x}" y="{y}" width="{width}" height="{height}" '
                 f'rx="{radius}" fill="{fill}" stroke="{frame[0]}" '
                 f'stroke-width="{frame[1]}"/>')

    def card(self, box, icon, content, frame=(EDGE, 1.25)):
        x, y = box[0], box[1]
        title, lines = content
        self.rect(box, frame=frame)
        if icon:
            self.icon(icon, (x + 14, y + 12))
        else:
            self.rect((x + 14, y + 12, 36, 36), '#eef1f6', (GRAY, 1.25), 9)
            self.text((x + 32, y + 37), '{ }', Style(17, '700', SLATE),
                      'middle')
        self.text((x + 62, y + 37), title, TITLE)
        for index, line in enumerate(lines):
            self.text((x + 16, y + 68 + index * 19), line)

    def chip(self, at, name, colors):
        self.rect((at[0], at[1], 223, 26), colors[1], (colors[0], 1.5), 13)
        self.text((at[0] + 14, at[1] + 17.5), name, TOPIC)

    def arrow(self, points, line):
        coordinates = ' '.join(f'{x},{y}' for x, y in points)
        marker = line.color[1:]
        dash = ' stroke-dasharray="6 5"' if line.dashed else ''
        start = f' marker-start="url(#a-{marker}-s)"' if line.both else ''
        self.add(f'<polyline points="{coordinates}" fill="none" '
                 f'stroke="{line.color}" stroke-width="{line.width}" '
                 f'stroke-linejoin="round"{dash} '
                 f'marker-end="url(#a-{marker})"{start}/>')

    def gap(self, start, end):
        self.add(f'<line x1="{start[0]}" y1="{start[1]}" x2="{end[0]}" '
                 f'y2="{end[1]}" stroke="{PANEL}" stroke-width="6"/>')

    def svg(self):
        markers = []
        for color in (BLUE, NAVY, GREEN, SLATE, GRAY):
            name = color[1:]
            for suffix, path, ref in (('', 'M0,0 L10,5 L0,10 z', 9),
                                      ('-s', 'M10,0 L0,5 L10,10 z', 1)):
                markers.append(
                    f'<marker id="a-{name}{suffix}" viewBox="0 0 10 10" '
                    f'refX="{ref}" refY="5" markerWidth="7" '
                    f'markerHeight="7" orient="auto"><path d="{path}" '
                    f'fill="{color}"/></marker>')
        head = [
            '<?xml version="1.0" encoding="UTF-8"?>',
            f'<svg xmlns="http://www.w3.org/2000/svg" '
            f'viewBox="0 0 {WIDTH} {HEIGHT}" width="{WIDTH}" '
            f'height="{HEIGHT}" role="img" aria-labelledby="t d">',
            f'<title id="t">{TITLE_TEXT}</title>',
            f'<desc id="d">{DESCRIPTION}</desc>', '<defs>', *markers, '</defs>',
            f'<rect width="{WIDTH}" height="{HEIGHT}" fill="#ffffff"/>'
        ]
        return '\n'.join(head + self.parts + ['</svg>', ''])


def machine(d):
    d.rect((330, 40, 905, 720), PANEL, ('#b5bcc8', 1.5), 18)
    d.icon('ec2', (350, 56), 42)
    d.text((404, 80), 'Amazon EC2: una sola máquina virtual', HEADING)
    d.text((404, 102), 'm7i.2xlarge · 8 vCPU · 32 GiB · IP pública fija · '
           'solo CloudFront puede conectarse al puerto 8080',
           Style(12.5, '400', MUTED))
    d.icon('docker', (1040, 56), 38)
    d.text((1086, 74), 'Docker Compose', Style(13, '700', INK))
    d.text((1086, 91), 'cada pieza es', NOTE)
    d.text((1086, 105), 'un contenedor', NOTE)


def outside(d):
    d.card((60, 300, 200, 80), 'user', ('Usuario', []))
    d.text((122, 360), 'navegador web')
    d.card((60, 459, 200, 100), 'cloudfront',
           ('CloudFront', ['puerta de entrada pública', 'con HTTPS']))
    d.arrow([(160, 383), (160, 456)], LINK_BOTH)
    d.text((174, 408), 'HTTPS', Style(13, '700', INK))
    d.text((174, 425), 'envía órdenes y recibe', NOTE)
    d.text((174, 441), 'las cifras en vivo', NOTE)
    d.arrow([(262, 509), (353, 509)], LINK_BOTH)
    d.text((307, 497), 'HTTP', LABEL, 'middle')


def services(d):
    d.card((355, 275, 225, 118), 'python', ('Generador', [
        '100 a 3.000 eventos por segundo', '1 % repetidos y 3 % tardíos',
        'y 100.000 clientes iniciales'
    ]))
    d.card((355, 450, 225, 118), 'fastapi', ('Backend', [
        'valida usuario y contraseña', 'sirve el dashboard',
        'envía las métricas en vivo'
    ]))
    d.card((355, 630, 225, 118), 'python', ('Verificador', [
        'lee cada movimiento de MRR', 'y lo guarda en PostgreSQL',
        'para sumarlos y comparar'
    ]), (GREEN, 2))
    d.card(
        (640, 116, 255, 94), None,
        ('Schema Registry',
         ['define el formato de los mensajes', 'lo usan al leer y escribir']))
    d.card(
        (985, 640, 230, 100), 'postgresql',
        ('PostgreSQL', ['precios y tasas de cambio', 'movimientos guardados']))


def kafka(d):
    d.rect((640, 235, 255, 355), frame=(BLUE, 2))
    d.icon('kafka', (654, 247))
    d.text((702, 272), 'Apache Kafka', TITLE)
    d.text((656, 312), 'ENTRADA', SECTION)
    d.chip((656, 325), 'membership_events', (BLUE, '#e9f0fd'))
    d.chip((656, 359), 'customers_initial', (BLUE, '#e9f0fd'))
    d.add('<line x1="656" y1="418" x2="879" y2="418" stroke="#e3e7ee" '
          'stroke-width="1.25"/>')
    d.text((656, 450), 'SALIDA DE FLINK', SECTION)
    d.chip((656, 462), 'membership_events_enriched', (GRAY, '#f0f2f5'))
    d.chip((656, 496), 'metrics', (NAVY, '#e6ecf5'))
    d.chip((656, 530), 'mrr_movements', (GREEN, '#e5f4e9'))


def flink(d):
    d.rect((985, 235, 230, 355), frame=(NAVY, 2.5))
    d.icon('flink', (999, 247))
    d.text((1047, 272), 'Apache Flink', TITLE)
    d.text((1001, 312), 'por cada evento:', Style(12.5, '700', INK))
    steps = [
        '• descarta si está repetido', '• busca su plan anterior',
        '• aplica el precio de la fecha', '• corrige si llegó tarde'
    ]
    for index, step in enumerate(steps):
        d.text((1001, 336 + index * 22), step, DARK)
    d.text((1001, 448), 'y produce a la vez:', Style(12.5, '700', INK))
    d.text((1001, 479), '→ evento enriquecido', DARK)
    d.text((1001, 513), '→ cambio en las métricas', DARK)
    d.text((1001, 547), '→ movimiento de MRR', DARK)
    d.text((1001, 566), 'estado en RocksDB, copia cada 2 s',
           Style(11.5, '400', MUTED))
    d.text((1001, 582), 'si cae, vuelve desde esa copia',
           Style(11.5, '400', MUTED))


def flows(d):
    d.arrow([(582, 338), (654, 338)], EVENTS)
    d.arrow([(582, 372), (654, 372)], EVENTS)
    d.arrow([(881, 338), (983, 338)], EVENTS)
    d.arrow([(881, 372), (983, 372)], EVENTS)
    d.text((932, 326), 'lee', Style(12.5, '700', BLUE), 'middle')
    d.arrow([(983, 475), (881, 475)], UNREAD)
    d.arrow([(983, 509), (881, 509)], DASHBOARD)
    d.arrow([(983, 543), (881, 543)], CHECK)
    d.text((940, 447), 'escribe', LABEL, 'middle')
    d.text((940, 462), 'una sola vez', NOTE, 'middle')
    d.arrow([(654, 509), (582, 509)], DASHBOARD)
    d.text((604, 497), 'métricas', Style(12, '700', NAVY), 'middle')
    d.text((610, 527), 'y retraso', Style(12, '400', NAVY), 'middle')
    d.arrow([(654, 543), (612, 543), (612, 650), (582, 650)], CHECK)
    d.arrow([(582, 690), (983, 690)], CHECK)
    d.text((782, 678), 'guarda cada movimiento', Style(12.5, '700', GREEN),
           'middle')
    d.arrow([(1100, 638), (1100, 592)], LINK)
    d.text((1112, 606), 'lee precios y tasas', NOTE)
    d.text((1112, 622), 'cada segundo', NOTE)


def control(d):
    d.arrow([(420, 448), (420, 397)], CONTROL)
    d.text((432, 408), 'controla', LABEL)
    d.text((432, 424), 'inicia, pausa, velocidad', NOTE)
    d.text((432, 440), 'y escenarios', NOTE)
    d.arrow([(420, 570), (420, 628)], CONTROL_BOTH)
    d.text((432, 596), 'pide la suma', LABEL)
    d.text((432, 612), 'de lo guardado', NOTE)
    d.arrow([(767, 212), (767, 233)], CONTROL)
    d.text((779, 227), 'guarda sus esquemas en Kafka', NOTE)
    d.gap((612, 608), (612, 620))
    d.arrow([(560, 570), (560, 614), (1040, 614), (1040, 592)], CONTROL)
    d.arrow([(1040, 614), (1040, 638)], CONTROL)
    d.text((1030, 607), 'estado del job y simular caída', LABEL, 'end')
    d.text((1030, 632), 'lee y cambia precios', LABEL, 'end')


def main():
    drawing = Drawing()
    for part in (machine, outside, services, kafka, flink, flows, control):
        part(drawing)
    OUTPUT.write_text(drawing.svg(), encoding='utf-8')
    print(f'{OUTPUT.name}: {OUTPUT.stat().st_size // 1024} KB')


if __name__ == '__main__':
    main()
