"""The 77 Thai provinces, as stored in rice_insurance.*.province_name (the Thai name = admbd adm1_th).

Copied from rnr-pipeline/src/rnr_pipeline/provinces.py (itself from drought-insurance/scripts/provinces.py). common-db-service
accepts English variants (KHON_KAEN, KHON KAEN, KHONKAEN) and resolves them to the Thai name; ``canonical_province`` does the
same, offline. A name that is not one of the 77 (a typo) is refused instead of silently reading zero rows.
"""
from __future__ import annotations

import unicodedata

API_TO_THAI: dict[str, str] = {
    "AMNATCHAROEN": "อำนาจเจริญ",
    "ANGTHONG": "อ่างทอง",
    "BANGKOK": "กรุงเทพมหานคร",
    "BUENGKAN": "บึงกาฬ",
    "BURIRAM": "บุรีรัมย์",
    "CHACHOENGSAO": "ฉะเชิงเทรา",
    "CHAINAT": "ชัยนาท",
    "CHAIYAPHUM": "ชัยภูมิ",
    "CHANTHABURI": "จันทบุรี",
    "CHIANGMAI": "เชียงใหม่",
    "CHIANGRAI": "เชียงราย",
    "CHONBURI": "ชลบุรี",
    "CHUMPHON": "ชุมพร",
    "KALASIN": "กาฬสินธุ์",
    "KAMPHAENGPHET": "กำแพงเพชร",
    "KANCHANABURI": "กาญจนบุรี",
    "KHONKAEN": "ขอนแก่น",
    "KRABI": "กระบี่",
    "LAMPANG": "ลำปาง",
    "LAMPHUN": "ลำพูน",
    "LOEI": "เลย",
    "LOPBURI": "ลพบุรี",
    "MAEHONGSON": "แม่ฮ่องสอน",
    "MAHASARAKHAM": "มหาสารคาม",
    "MUKDAHAN": "มุกดาหาร",
    "NAKHONNAYOK": "นครนายก",
    "NAKHONPATHOM": "นครปฐม",
    "NAKHONPHANOM": "นครพนม",
    "NAKHONRATCHASIMA": "นครราชสีมา",
    "NAKHONSAWAN": "นครสวรรค์",
    "NAKHONSITHAMMARAT": "นครศรีธรรมราช",
    "NAN": "น่าน",
    "NARATHIWAT": "นราธิวาส",
    "NONGBUALAMPHU": "หนองบัวลำภู",
    "NONGKHAI": "หนองคาย",
    "NONTHABURI": "นนทบุรี",
    "PATHUMTHANI": "ปทุมธานี",
    "PATTANI": "ปัตตานี",
    "PHANGNGA": "พังงา",
    "PHATTHALUNG": "พัทลุง",
    "PHAYAO": "พะเยา",
    "PHETCHABUN": "เพชรบูรณ์",
    "PHETCHABURI": "เพชรบุรี",
    "PHICHIT": "พิจิตร",
    "PHITSANULOK": "พิษณุโลก",
    "PHRAE": "แพร่",
    "PHRANAKHONSIAYUTTHAYA": "พระนครศรีอยุธยา",
    "PHUKET": "ภูเก็ต",
    "PRACHINBURI": "ปราจีนบุรี",
    "PRACHUAPKHIRIKHAN": "ประจวบคีรีขันธ์",
    "RANONG": "ระนอง",
    "RATCHABURI": "ราชบุรี",
    "RAYONG": "ระยอง",
    "ROIET": "ร้อยเอ็ด",
    "SAKAEO": "สระแก้ว",
    "SAKONNAKHON": "สกลนคร",
    "SAMUTPRAKAN": "สมุทรปราการ",
    "SAMUTSAKHON": "สมุทรสาคร",
    "SAMUTSONGKHRAM": "สมุทรสงคราม",
    "SARABURI": "สระบุรี",
    "SATUN": "สตูล",
    "SINGBURI": "สิงห์บุรี",
    "SISAKET": "ศรีสะเกษ",
    "SONGKHLA": "สงขลา",
    "SUKHOTHAI": "สุโขทัย",
    "SUPHANBURI": "สุพรรณบุรี",
    "SURATTHANI": "สุราษฎร์ธานี",
    "SURIN": "สุรินทร์",
    "TAK": "ตาก",
    "TRANG": "ตรัง",
    "TRAT": "ตราด",
    "UBONRATCHATHANI": "อุบลราชธานี",
    "UDONTHANI": "อุดรธานี",
    "UTHAITHANI": "อุทัยธานี",
    "UTTARADIT": "อุตรดิตถ์",
    "YALA": "ยะลา",
    "YASOTHON": "ยโสธร",
}

THAI_NAMES: frozenset[str] = frozenset(API_TO_THAI.values())


def canonical_province(value: str) -> str | None:
    """Thai province name for a Thai name or an English variant; None when it is neither."""
    s = unicodedata.normalize("NFC", value).strip()
    if s in THAI_NAMES:
        return s
    key = "".join(ch for ch in s.upper() if ch.isalnum() and ch.isascii())
    return API_TO_THAI.get(key)
