import pandas as pd
from reportlab.platypus import (
    SimpleDocTemplate,
    Table,
    TableStyle,
    Paragraph,
    Spacer
)
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.pagesizes import A4

# Read CSV report
df = pd.read_csv("reports/reconciliation_report.csv")

# Create PDF
pdf = SimpleDocTemplate(
    f"reports/final_report_{pd.Timestamp.now().strftime('%Y%m%d_%H%M%S')}.pdf",
    pagesize=A4
)

styles = getSampleStyleSheet()

elements = []

# Title
title = Paragraph(
    "FinTech Fraud Detection Reconciliation Report",
    styles['Title']
)

elements.append(title)
elements.append(Spacer(1, 20))

# Description
description = Paragraph(
    "This report summarizes validated and fraudulent transactions "
    "processed by the real-time fraud detection pipeline.",
    styles['BodyText']
)

elements.append(description)
elements.append(Spacer(1, 20))

# Table Data
data = [df.columns.tolist()] + df.values.tolist()

table = Table(data)

table.setStyle(TableStyle([
    ('BACKGROUND', (0,0), (-1,0), colors.darkblue),
    ('TEXTCOLOR', (0,0), (-1,0), colors.white),

    ('FONTNAME', (0,0), (-1,0), 'Helvetica-Bold'),

    ('BACKGROUND', (0,1), (-1,-1), colors.beige),

    ('GRID', (0,0), (-1,-1), 1, colors.black),

    ('ALIGN', (0,0), (-1,-1), 'CENTER'),

    ('BOTTOMPADDING', (0,0), (-1,0), 12),
]))

elements.append(table)

# Build PDF
pdf.build(elements)

print("PDF report generated successfully!")