"""Validation rules for the GDELT Silver layer.

GDELT 2.0 uses two different country-code systems in one row:

* ``actor[12]countrycode``         — ISO 3166-1 alpha-3 (``JPN``, ``TWN``)
* ``actiongeo_countrycode`` et al. — GDELT Geo dictionary, FIPS 10-4 style
  alpha-2 (``JA``=Japan, ``GM``=Germany, ``UK``=United Kingdom, ``CH``=China)

The allow-lists below were generated from the open ``datasets/country-codes``
collection (https://github.com/datasets/country-codes, ISO 3166-1 alpha-2/3 +
FIPS 10-4 columns) — do not hand-edit. The Silver pipeline never drops rows
over an unknown code: it flags the row (``dq_flags``) and the data-quality
report lists top unknown values, so the lists stay evidence-driven.

Also holds the CAMEO root-event labels (eventrootcode -> description) and the
Spark struct-schema builder for the Kafka envelope's ``raw`` payload.
"""

# ---------------------------------------------------------------------------
# Actor country codes — ISO 3166-1 alpha-3 (+ historical GDELT actor-map values)
# ---------------------------------------------------------------------------
ISO3 = frozenset("""
    ABW AFG AGO AIA ALA ALB AND ARE ARG ARM ASM ATA ATF ATG AUS AUT AZE BDI
    BEL BEN BES BFA BGD BGR BHR BHS BIH BLM BLR BLZ BMU BOL BRA BRB BRN BTN
    BVT BWA CAF CAN CCK CHE CHL CHN CIV CMR COD COG COK COL COM CPV CRI CUB
    CUW CXR CYM CYP CZE DEU DJI DMA DNK DOM DZA ECU EGY ERI ESH ESP EST ETH
    FIN FJI FLK FRA FRO FSM GAB GBR GEO GGY GHA GIB GIN GLP GMB GNB GNQ GRC
    GRD GRL GTM GUF GUM GUY HKG HMD HND HRV HTI HUN IDN IMN IND IOT IRL IRN
    IRQ ISL ISR ITA JAM JEY JOR JPN KAZ KEN KGZ KHM KIR KNA KOR KWT LAO LBN
    LBR LBY LCA LIE LKA LSO LTU LUX LVA MAC MAF MAR MCO MDA MDG MDV MEX MHL
    MKD MLI MLT MMR MNE MNG MNP MOZ MRT MSR MTQ MUS MWI MYS MYT NAM NCL NER
    NFK NGA NIC NIU NLD NOR NPL NRU NZL OMN PAK PAN PCN PER PHL PLW PNG POL
    PRI PRK PRT PRY PSE PYF QAT REU ROU RUS RWA SAU SDN SEN SGP SGS SHN SJM
    SLB SLE SLV SMR SOM SPM SRB SSD STP SUR SVK SVN SWE SWZ SXM SYC SYR TCA
    TCD TGO THA TJK TKL TKM TLS TON TTO TUN TUR TUV TWN TZA UGA UKR UMI URY
    USA UZB VAT VCT VEN VGB VIR VNM VUT WLF WSM YEM ZAF ZMB ZWE
""".split())

# Not ISO 3166-1, but present in GDELT's actor country dictionary: historical
# states, partially-recognised territories, and supranational/regional actors.
# The regional block (observed 100% consistently in the DQ-report "unknown"
# listing: each maps to region names like "AFRICA", "THE EU", "NATO", "ASEAN",
# "ECOWAS", or maritime/geographic actor names) is how GDELT encodes actors
# that are alliances, continental bodies, or sea regions rather than states.
ACTOR3_HISTORIC = frozenset(['KOS', 'KSV', 'SOP', 'ZAI', 'TMP'])  # incl. East Timor
ACTOR3_REGIONAL = frozenset([
    'AFR',  # Africa / African Union
    'CRB',  # Caribbean / CARICOM
    'EAF',  # East Africa / IGAD
    'EUR',  # Europe / EU institutions
    'MEA',  # Middle East / Arabian Sea actors
    'NMR',  # North America
    'PGS',  # Persian Gulf
    'SAS',  # South Asia / SAARC
    'SAF',  # Southern Africa (SADC)
    'SCN',  # Nordic Council
    'SEA',  # Southeast Asia / ASEAN
    'WAF',  # West Africa / ECOWAS
    'WST',  # The West / NATO
])
# Second evidence pass (all verified against the rows' own actor1name values):
# continent-keyed multilateral bodies.
ACTOR3_ORG_BY_CONTINENT = frozenset([
    'ASA',  # Asian Development Bank, Economic Cooperation Organization
    'CAS',  # Commonwealth of Independent States, Shanghai Cooperation Org
])
ACTOR3_EXTRA = ACTOR3_HISTORIC | ACTOR3_REGIONAL | ACTOR3_ORG_BY_CONTINENT
KNOWN_ACTOR3 = ISO3 | ACTOR3_EXTRA

# ---------------------------------------------------------------------------
# Geo country codes — union of ISO 3166-1 alpha-2 and FIPS 10-4 codes.
# Several FIPS codes overlap with unrelated ISO codes (ZA=FIPS Zambia vs
# ISO South Africa); acceptable for an allow-list, which answers "could GDELT
# legitimately emit this", not "which country is this".
# ---------------------------------------------------------------------------
ISO2 = frozenset("""
    AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ
    BL BM BN BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR
    CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR
    GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU
    ID IE IL IM IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ
    LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ
    MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF
    PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI
    SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR
    TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW
""".split())

# FIPS 10-4 style codes not equal to any ISO alpha-2 value, plus codes seen in
# GDELT daily files for non-state or historical designations: OS/OC (seas and
# oceans), GZ/WE/KV (Gaza Strip, West Bank, Kosovo), NT (Netherlands Antilles),
# YI (Yugoslavia), RI/RB (Serbia pre/post-2006 FIPS codes).
FIPS_ONLY = frozenset("""
    A AA AC AJ AN AV AY BC BK BP BU BX CB CE CJ CQ CS CT DA DR EI EK EN EZ FG
    FP FS GJ GK GV GZ HA HO IC IV IZ JA JN KS KT KU KV LE LG LH LO MB MI MJ
    NH NN NS NT OC OS OD PC PO PP PU RB RI RM RN RP RQ SF SP SU SV SW TB TI
    TP TS TU TX UC UK UP UV VM VQ VT WA WI WE WZ YM YI ZI
""".split())

KNOWN_GEO2 = ISO2 | FIPS_ONLY

# ---------------------------------------------------------------------------
# CAMEO root event codes (first two digits of eventcode)
# ---------------------------------------------------------------------------
CAMEO_ROOTS = {
    "01": "MAKE PUBLIC STATEMENT",
    "02": "APPEAL",
    "03": "EXPRESS INTENT TO COOPERATE",
    "04": "CONSULT",
    "05": "ENGAGE IN DIPLOMATIC COOPERATION",
    "06": "ENGAGE IN MATERIAL COOPERATION",
    "07": "PROVIDE ASSISTANCE",
    "08": "YIELD",
    "09": "INVESTIGATE",
    "10": "DEMAND",
    "11": "DISAPPROVE",
    "12": "REJECT",
    "13": "THREATEN",
    "14": "PROTEST",
    "15": "EXHIBIT FORCE POSTURE",
    "16": "REDUCE RELATIONS",
    "17": "COERCE",
    "18": "ASSAULT",
    "19": "FIGHT",
    "20": "MASS VICTIMIZE",
}


def raw_struct_schema(cols) -> str:
    """Spark struct schema string for the envelope's `raw` payload (all strings)."""
    return "STRUCT<" + ",".join("{}:string".format(c) for c in cols) + ">"
