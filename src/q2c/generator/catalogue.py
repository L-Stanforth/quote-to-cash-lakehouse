"""Static reference data: product catalogue, currencies and countries.

The catalogue has a generic industrial automation flavour. Names are deliberately
made up and carry no real brand or vendor, so nothing here can be mistaken for a
real price list.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ProductSpec:
    """One catalogue entry. ``gbp_price`` is the starting GBP list price."""

    sku: str
    name: str
    family: str
    unit: str
    gbp_price: float
    qty_range: tuple[int, int]


# family, SKU prefix, unit of measure, typical quantity range, [(name, GBP price)]
_FAMILIES: list[tuple[str, str, str, tuple[int, int], list[tuple[str, float]]]] = [
    (
        "Controllers",
        "CTL",
        "Each",
        (1, 12),
        [
            ("PLC Controller 1200", 1450.00),
            ("PLC Controller 1500", 3200.00),
            ("Compact PLC Controller 800", 680.00),
            ("Safety PLC Controller 300", 2750.00),
            ("Motion Controller 900", 4100.00),
        ],
    ),
    (
        "HMI & Displays",
        "HMI",
        "Each",
        (1, 10),
        [
            ("HMI Panel 7in", 780.00),
            ("HMI Panel 10in", 1150.00),
            ("HMI Panel 15in", 1890.00),
            ("Industrial Monitor 19in", 920.00),
            ("Handheld Operator Terminal", 1320.00),
        ],
    ),
    (
        "Sensors",
        "SEN",
        "Each",
        (5, 80),
        [
            ("Proximity Sensor M12", 38.50),
            ("Photoelectric Sensor Standard", 64.00),
            ("Pressure Transmitter 0-10bar", 210.00),
            ("Temperature Probe PT100", 46.00),
            ("Vibration Sensor Triaxial", 385.00),
        ],
    ),
    (
        "Drives & Motors",
        "DRV",
        "Each",
        (1, 20),
        [
            ("Variable Frequency Drive 2.2kW", 540.00),
            ("Variable Frequency Drive 7.5kW", 1120.00),
            ("Servo Motor 1kW", 890.00),
            ("Servo Drive 1kW", 760.00),
            ("Gear Motor 0.75kW", 410.00),
        ],
    ),
    (
        "Networking",
        "NET",
        "Each",
        (1, 15),
        [
            ("Industrial Ethernet Switch 8-port", 295.00),
            ("Managed Ethernet Switch 24-port", 1180.00),
            ("Industrial Wireless Access Point", 640.00),
            ("Serial-to-Ethernet Gateway", 265.00),
            ("Fibre Media Converter", 180.00),
        ],
    ),
    (
        "Power & Safety",
        "PWR",
        "Each",
        (1, 25),
        [
            ("DIN Rail Power Supply 24V 10A", 145.00),
            ("UPS 1.5kVA", 720.00),
            ("Safety Relay Module", 205.00),
            ("Emergency Stop Station", 86.00),
            ("Light Curtain 600mm", 980.00),
        ],
    ),
    (
        "Edge & Gateways",
        "EDG",
        "Each",
        (1, 10),
        [
            ("Edge Gateway Basic", 760.00),
            ("Edge Gateway Pro", 1650.00),
            ("Protocol Converter OPC UA", 1120.00),
            ("Data Logger 16-channel", 590.00),
            ("Remote IO Module 32-point", 430.00),
        ],
    ),
    (
        "Software Licences",
        "SWL",
        "Licence",
        (1, 30),
        [
            ("SCADA Server Licence", 8500.00),
            ("SCADA Client Licence", 950.00),
            ("Historian Licence 5000 Tags", 6200.00),
            ("Batch Manager Licence", 7400.00),
            ("Analytics Add-on Licence", 3100.00),
        ],
    ),
    (
        "Services",
        "SVC",
        "Day",
        (2, 40),
        [
            ("Commissioning Day", 780.00),
            ("Site Survey Day", 690.00),
            ("Engineering Design Day", 820.00),
            ("Remote Support Day", 560.00),
            ("Project Management Day", 740.00),
        ],
    ),
    (
        "Support Contracts",
        "SUP",
        "Year",
        (1, 5),
        [
            ("Annual Support Contract", 2400.00),
            ("Premium Support Contract", 5200.00),
            ("Software Maintenance Plan", 1800.00),
            ("Hardware Warranty Extension", 950.00),
            ("Call-out Cover 24x7", 3600.00),
        ],
    ),
    (
        "Cabling & Accessories",
        "CAB",
        "Each",
        (2, 60),
        [
            ("Control Cable 100m", 210.00),
            ("Control Cabinet 800x600", 460.00),
            ("Terminal Block Kit", 74.00),
            ("Connector Pack M12", 52.00),
            ("Mounting Rail Kit", 38.00),
        ],
    ),
    (
        "Training",
        "TRN",
        "Each",
        (1, 8),
        [
            ("Operator Training Course", 1250.00),
            ("Engineer Training Course", 2100.00),
            ("Safety Awareness Workshop", 890.00),
            ("E-learning Pack", 320.00),
            ("On-site Training Day", 950.00),
        ],
    ),
]


def _build_catalogue() -> list[ProductSpec]:
    specs: list[ProductSpec] = []
    for family, prefix, unit, qty_range, items in _FAMILIES:
        for index, (name, price) in enumerate(items, start=1):
            specs.append(
                ProductSpec(
                    sku=f"{prefix}-{1000 + index:04d}",
                    name=name,
                    family=family,
                    unit=unit,
                    gbp_price=price,
                    qty_range=qty_range,
                )
            )
    return specs


CATALOGUE: list[ProductSpec] = _build_catalogue()

# FX multipliers against GBP live in config.py (CURRENCY_RATES).

# country, currency, sampling weight, cities
COUNTRIES: list[tuple[str, str, int, list[str]]] = [
    ("United Kingdom", "GBP", 60, ["Manchester", "Leeds", "Birmingham", "Bristol", "Glasgow"]),
    ("Ireland", "EUR", 7, ["Dublin", "Cork", "Galway"]),
    ("Germany", "EUR", 8, ["Munich", "Stuttgart", "Hamburg"]),
    ("France", "EUR", 5, ["Lyon", "Toulouse", "Lille"]),
    ("Netherlands", "EUR", 5, ["Rotterdam", "Eindhoven", "Utrecht"]),
    ("United States", "USD", 15, ["Chicago", "Houston", "Detroit", "Atlanta"]),
]
COUNTRY_CURRENCY: dict[str, str] = {name: cur for name, cur, _, _ in COUNTRIES}

INDUSTRIES = (
    "Manufacturing",
    "Energy",
    "Utilities",
    "Food & Beverage",
    "Pharmaceuticals",
    "Automotive",
    "Logistics",
)

JOB_TITLES = (
    "Operations Manager",
    "Plant Engineer",
    "Procurement Lead",
    "Head of Engineering",
    "Maintenance Supervisor",
    "Finance Director",
)

PROJECT_PHRASES = (
    "PLC Upgrade",
    "SCADA Replacement",
    "Line Automation",
    "Plant Monitoring",
    "Energy Management",
    "Packaging Line Retrofit",
    "Safety System Refresh",
    "Remote Telemetry",
    "Control Room Modernisation",
    "Support Renewal",
)
