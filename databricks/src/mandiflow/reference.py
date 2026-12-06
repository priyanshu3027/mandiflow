"""Reference data that the source does not carry.

Agmarknet spells some states and union territories differently from their
official names, and has no notion of region. Both are fixed here, in one
place, so every layer uses the same names.
"""

from __future__ import annotations

# Source spelling (lower-cased) -> official name.
STATE_ALIASES: dict[str, str] = {
    "andaman and nicobar": "Andaman and Nicobar Islands",
    "chattisgarh": "Chhattisgarh",
    "jammu & kashmir": "Jammu and Kashmir",
    "kerala": "Keralam",
    "nct of delhi": "Delhi",
    "orissa": "Odisha",
    "pondicherry": "Puducherry",
    "uttaranchal": "Uttarakhand",
    "uttrakhand": "Uttarakhand",
}

# Official name -> region, following the zonal councils of India.
STATE_REGIONS: dict[str, str] = {
    "Andaman and Nicobar Islands": "South",
    "Andhra Pradesh": "South",
    "Arunachal Pradesh": "North East",
    "Assam": "North East",
    "Bihar": "East",
    "Chandigarh": "North",
    "Chhattisgarh": "Central",
    "Dadra and Nagar Haveli": "West",
    "Daman and Diu": "West",
    "Delhi": "North",
    "Goa": "West",
    "Gujarat": "West",
    "Haryana": "North",
    "Himachal Pradesh": "North",
    "Jammu and Kashmir": "North",
    "Jharkhand": "East",
    "Karnataka": "South",
    "Keralam": "South",
    "Ladakh": "North",
    "Lakshadweep": "South",
    "Madhya Pradesh": "Central",
    "Maharashtra": "West",
    "Manipur": "North East",
    "Meghalaya": "North East",
    "Mizoram": "North East",
    "Nagaland": "North East",
    "Odisha": "East",
    "Puducherry": "South",
    "Punjab": "North",
    "Rajasthan": "North",
    "Sikkim": "North East",
    "Tamil Nadu": "South",
    "Telangana": "South",
    "Tripura": "North East",
    "Uttar Pradesh": "Central",
    "Uttarakhand": "Central",
    "West Bengal": "East",
}

UNKNOWN_REGION = "Unknown"

# Lowest believable price, in rupees per quintal (10 paise a kilogram). Some
# markets enter 0.01 or 1 where they have no price to report; nothing is traded
# that cheaply, and such rows would wreck every average they take part in.
PRICE_FLOOR_PER_QUINTAL = 10
