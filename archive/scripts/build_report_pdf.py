import re, html
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Image, PageBreak, KeepTogether

src='/home/spark/work/rapport_final_jalon2.md'
out='/home/spark/work/rapport_final_jalon2.pdf'
pdfmetrics.registerFont(TTFont('DejaVu','/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'))
pdfmetrics.registerFont(TTFont('DejaVu-Bold','/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'))
styles=getSampleStyleSheet()
styles.add(ParagraphStyle(name='Cover',parent=styles['Title'],fontName='DejaVu-Bold',fontSize=23,leading=28,textColor=colors.HexColor('#163A5F'),alignment=TA_CENTER,spaceAfter=14))
styles.add(ParagraphStyle(name='H1x',parent=styles['Heading1'],fontName='DejaVu-Bold',fontSize=15,leading=19,textColor=colors.HexColor('#163A5F'),spaceBefore=10,spaceAfter=7,keepWithNext=True))
styles.add(ParagraphStyle(name='H2x',parent=styles['Heading2'],fontName='DejaVu-Bold',fontSize=12,leading=15,textColor=colors.HexColor('#245A81'),spaceBefore=8,spaceAfter=5,keepWithNext=True))
styles.add(ParagraphStyle(name='Bodyx',parent=styles['BodyText'],fontName='DejaVu',fontSize=9.2,leading=13.3,spaceAfter=5))
styles.add(ParagraphStyle(name='Bulletx',parent=styles['BodyText'],fontName='DejaVu',fontSize=9,leading=12.5,leftIndent=13,firstLineIndent=-8,spaceAfter=3))
styles.add(ParagraphStyle(name='Smallx',parent=styles['BodyText'],fontName='DejaVu',fontSize=8,leading=10,textColor=colors.HexColor('#566573')))

def inline(s):
    s=html.escape(s,quote=False)
    s=re.sub(r'\*\*(.+?)\*\*',r'<b>\1</b>',s)
    s=re.sub(r'`(.+?)`',r'<font name="Courier">\1</font>',s)
    s=re.sub(r'\[(.+?)\]\((https?://[^)]+)\)',r'<link href="\2" color="#1769aa">\1</link>',s)
    return s

doc=SimpleDocTemplate(out,pagesize=A4,rightMargin=19*mm,leftMargin=19*mm,topMargin=18*mm,bottomMargin=17*mm,title='Pedali.ma — Rapport final du jalon 2',author='Projet Pedali.ma')
story=[]
lines=open(src,encoding='utf-8').read().splitlines()
in_code=False; code=[]; first=True; image_added=False
for line in lines:
    if line.startswith('```'):
        if in_code:
            story.append(Paragraph(inline('   '.join(code)),styles['Smallx'])); story.append(Spacer(1,4)); code=[]
        in_code=not in_code; continue
    if in_code: code.append(line); continue
    if not line.strip(): continue
    if line.startswith('# '): story.append(Paragraph(inline(line[2:]),styles['Cover'] if first else styles['H1x'])); first=False
    elif line.startswith('## '): story.append(Paragraph(inline(line[3:]),styles['H1x']))
    elif line.startswith('### '): story.append(Paragraph(inline(line[4:]),styles['H2x']))
    elif line.startswith('- '): story.append(Paragraph('• '+inline(line[2:]),styles['Bulletx']))
    else: story.append(Paragraph(inline(line),styles['Bodyx']))
    if 'screenshots/p6_graph_network_50k.png' in line and not image_added:
        img='/home/spark/work/p6_graph_network.png'
        story.append(Spacer(1,5)); story.append(Image(img,width=165*mm,height=121*mm,kind='proportional')); story.append(Paragraph('Figure — réseau des 80 stations les mieux classées par PageRank et de 180 corridors fréquents.',styles['Smallx']))
        image_added=True

def footer(canvas,doc):
    canvas.saveState(); w,h=A4
    canvas.setStrokeColor(colors.HexColor('#CCD6DD')); canvas.line(19*mm,13*mm,w-19*mm,13*mm)
    canvas.setFont('DejaVu',7); canvas.setFillColor(colors.HexColor('#566573'))
    canvas.drawString(19*mm,8*mm,'Pedali.ma — Jalon 2 | exécution locale Spark 3.5.3')
    canvas.drawRightString(w-19*mm,8*mm,f'Page {doc.page}')
    canvas.restoreState()
doc.build(story,onFirstPage=footer,onLaterPages=footer)
print(out)
