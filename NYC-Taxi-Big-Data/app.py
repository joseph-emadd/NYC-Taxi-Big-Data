import streamlit as st
import pandas as pd
import shapefile
import pydeck as pdk
from kafka import KafkaConsumer
from pyproj import Transformer
import time


# =========================================================
# STREAMLIT CONFIG
# =========================================================

st.set_page_config(
    page_title="NYC Taxi Real-Time Dashboard",
    page_icon="🚕",
    layout="wide"
)

st.title("🚕 NYC Taxi Real-Time Dashboard")
st.subheader("Live Taxi Demand Monitoring")


# =========================================================
# COORDINATE TRANSFORMATION
# EPSG:2263 -> EPSG:4326
# =========================================================

transformer = Transformer.from_crs(
    "EPSG:2263",
    "EPSG:4326",
    always_xy=True
)


# =========================================================
# LOAD TAXI ZONES
# =========================================================

@st.cache_data
def load_zones():

    sf = shapefile.Reader(
        "/home/bigdata/Desktop/taxi_zones/taxi_zones.shp"
    )

    fields = [
        field[0]
        for field in sf.fields[1:]
    ]

    zones_data = []

    for record, shape in zip(
        sf.records(),
        sf.shapes()
    ):

        properties = dict(
            zip(fields, record)
        )

        location_id = int(
            properties["LocationID"]
        )

        points = shape.points
        parts = list(shape.parts)

        polygons = []

        for i in range(len(parts)):

            start = parts[i]

            if i < len(parts) - 1:
                end = parts[i + 1]
            else:
                end = len(points)

            polygon = []

            for point in points[start:end]:

                x = point[0]
                y = point[1]

                lon, lat = transformer.transform(
                    x,
                    y
                )

                polygon.append(
                    [lon, lat]
                )

            if len(polygon) >= 3:

                polygons.append(
                    polygon
                )

        zones_data.append({

            "LocationID":
                location_id,

            "zone":
                properties.get(
                    "zone",
                    ""
                ),

            "borough":
                properties.get(
                    "borough",
                    ""
                ),

            "polygons":
                polygons
        })

    return zones_data


zones = load_zones()


# =========================================================
# KAFKA CONSUMER
# =========================================================

@st.cache_resource
def create_consumer():

    return KafkaConsumer(

        "taxi_demand",

        bootstrap_servers=[
            "localhost:9092"
        ],

        auto_offset_reset="latest",

        enable_auto_commit=True,

        group_id="streamlit-dashboard",

        value_deserializer=lambda x:
            x.decode("utf-8")
    )


consumer = create_consumer()


# =========================================================
# PERSISTENT LIVE DEMAND
# =========================================================

if "live_demand" not in st.session_state:

    st.session_state.live_demand = {}


# =========================================================
# READ REAL-TIME DEMAND FROM KAFKA
# =========================================================

records = consumer.poll(

    timeout_ms=1000,

    max_records=100
)


for partition, messages in records.items():

    for message in messages:

        try:

            value = message.value.strip()

            parts = value.split(",")

            if len(parts) == 2:

                location_id = int(
                    parts[0]
                )

                demand = int(
                    parts[1]
                )

                st.session_state.live_demand[
                    location_id
                ] = demand

        except Exception:

            pass


# =========================================================
# ADD DEMAND TO ZONES
# =========================================================

for zone in zones:

    location_id = zone[
        "LocationID"
    ]

    zone["demand"] = (
        st.session_state.live_demand.get(
            location_id,
            0
        )
    )


# =========================================================
# METRICS
# =========================================================

total_demand = sum(

    zone["demand"]

    for zone in zones
)


active_zones = sum(

    1

    for zone in zones

    if zone["demand"] > 0
)


max_demand = max(

    (
        zone["demand"]

        for zone in zones
    ),

    default=0
)


col1, col2, col3 = st.columns(3)


col1.metric(
    "Real-Time Trips",
    total_demand
)


col2.metric(
    "Active Zones",
    active_zones
)


col3.metric(
    "Highest Demand",
    max_demand
)


# =========================================================
# CREATE POLYGON DATA
# =========================================================

polygon_data = []


for zone in zones:

    demand = zone["demand"]


    # =====================================================
    # DETERMINE COLOR
    # =====================================================

    if demand == 0:

        color = [
            120,
            120,
            120,
            100
        ]

    elif max_demand <= 0:

        color = [
            120,
            120,
            120,
            100
        ]

    else:

        ratio = (
            demand /
            max_demand
        )

        # Very High
        if ratio >= 0.75:

            color = [
                255,
                0,
                0,
                230
            ]

        # High
        elif ratio >= 0.50:

            color = [
                255,
                120,
                0,
                230
            ]

        # Medium
        elif ratio >= 0.25:

            color = [
                255,
                210,
                0,
                230
            ]

        # Low
        else:

            color = [
                0,
                200,
                70,
                230
            ]


    # =====================================================
    # ADD POLYGONS
    # =====================================================

    for polygon in zone["polygons"]:

        polygon_data.append({

            "polygon":
                polygon,

            "LocationID":
                zone["LocationID"],

            "zone":
                zone["zone"],

            "borough":
                zone["borough"],

            "demand":
                demand,

            "color":
                color
        })


# =========================================================
# MAP
# =========================================================

st.subheader(
    "📍 Real-Time Taxi Demand"
)


layer = pdk.Layer(

    "PolygonLayer",

    data=polygon_data,

    get_polygon="polygon",

    get_fill_color="color",

    get_line_color=[
        255,
        255,
        255,
        180
    ],

    line_width_min_pixels=1,

    pickable=True,

    auto_highlight=True
)


# =========================================================
# NYC VIEW
# =========================================================

view_state = pdk.ViewState(

    latitude=40.730610,

    longitude=-73.935242,

    zoom=9.8,

    pitch=0
)


# =========================================================
# DARK MAP
# =========================================================

deck = pdk.Deck(

    layers=[
        layer
    ],

    initial_view_state=
        view_state,

    map_style="dark",

    tooltip={

        "html": """

        <b>Zone:</b> {zone}<br/>

        <b>Borough:</b> {borough}<br/>

        <b>Location ID:</b> {LocationID}<br/>

        <b>Demand:</b> {demand}

        """,

        "style": {

            "backgroundColor":
                "black",

            "color":
                "white"
        }
    }
)


st.pydeck_chart(

    deck,

    use_container_width=True
)


# =========================================================
# LEGEND
# =========================================================

st.markdown(
    """
### Demand Level

⚪ **No Demand** &nbsp;&nbsp;&nbsp;
🟢 **Low** &nbsp;&nbsp;&nbsp;
🟡 **Medium** &nbsp;&nbsp;&nbsp;
🟠 **High** &nbsp;&nbsp;&nbsp;
🔴 **Very High**
"""
)


# =========================================================
# DEMAND TABLE
# =========================================================

st.subheader(
    "Live Demand by Zone"
)


table_data = []


for zone in zones:

    table_data.append({

        "LocationID":
            zone["LocationID"],

        "zone":
            zone["zone"],

        "borough":
            zone["borough"],

        "demand":
            zone["demand"]
    })


table = pd.DataFrame(
    table_data
)


table = table.sort_values(

    "demand",

    ascending=False
)


st.dataframe(

    table.head(20),

    use_container_width=True
)


# =========================================================
# MADE BY
# =========================================================

st.markdown(
    """
    <br><br>
    <div style="
        text-align: center;
        color: gray;
        font-size: 14px;
        padding: 20px;
    ">
        Made by Joseph
    </div>
    """,
    unsafe_allow_html=True
)


# =========================================================
# AUTO REFRESH EVERY 60 SECONDS
# =========================================================

time.sleep(60)

st.experimental_rerun()
