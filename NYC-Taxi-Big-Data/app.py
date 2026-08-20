import streamlit as st
import pandas as pd
import shapefile
import pydeck as pdk
from kafka import KafkaConsumer
import time

st.set_page_config(
    page_title="NYC Taxi Real-Time Dashboard",
    page_icon="🚕",
    layout="wide"
)

st.title("🚕 NYC Taxi Real-Time Dashboard")
st.subheader("Live Taxi Demand Monitoring")


# =========================
# Load Taxi Zones
# =========================

@st.cache_data
def load_zones():

    sf = shapefile.Reader(
        "/home/bigdata/Desktop/taxi_zones/taxi_zones.shp"
    )

    fields = [field[0] for field in sf.fields[1:]]

    features = []

    for record, shape in zip(sf.records(), sf.shapes()):

        properties = dict(zip(fields, record))

        properties["LocationID"] = int(
            properties["LocationID"]
        )

        features.append({
            "type": "Feature",
            "properties": properties,
            "geometry": shape.__geo_interface__
        })

    return {
        "type": "FeatureCollection",
        "features": features
    }


zones = load_zones()


# =========================
# Kafka Consumer
# =========================

@st.cache_resource
def create_consumer():

    return KafkaConsumer(
        "taxi_demand",
        bootstrap_servers=["localhost:9092"],
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="streamlit-dashboard",
        value_deserializer=lambda x: x.decode("utf-8")
    )


consumer = create_consumer()


# =========================
# Persistent Live Demand
# =========================

if "live_demand" not in st.session_state:

    st.session_state.live_demand = {}


# =========================
# Read Real-Time Demand
# =========================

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

                location_id = int(parts[0])
                demand = int(parts[1])

                # Store latest result received from Flink
                st.session_state.live_demand[
                    location_id
                ] = demand

        except Exception:
            pass


# =========================
# Demand DataFrame
# =========================

if st.session_state.live_demand:

    demand_df = pd.DataFrame(
        [
            {
                "LocationID": location_id,
                "demand": demand
            }

            for location_id, demand
            in st.session_state.live_demand.items()
        ]
    )

else:

    demand_df = pd.DataFrame(
        columns=[
            "LocationID",
            "demand"
        ]
    )


# =========================
# Add Demand To Zones
# =========================

for feature in zones["features"]:

    location_id = int(
        feature["properties"]["LocationID"]
    )

    matching = demand_df[
        demand_df["LocationID"] == location_id
    ]

    if len(matching) > 0:

        demand = int(
            matching.iloc[0]["demand"]
        )

    else:

        demand = 0

    feature["properties"]["demand"] = demand


# =========================
# Metrics
# =========================

total_demand = sum(
    feature["properties"]["demand"]
    for feature in zones["features"]
)


active_zones = sum(
    1
    for feature in zones["features"]
    if feature["properties"]["demand"] > 0
)


max_demand = max(
    (
        feature["properties"]["demand"]
        for feature in zones["features"]
    ),
    default=0
)


col1, col2, col3 = st.columns(3)


col1.metric(
    "🚕 Real-Time Trips",
    total_demand
)


col2.metric(
    "📍 Active Zones",
    active_zones
)


col3.metric(
    "🔥 Highest Demand",
    max_demand
)


# =========================
# Map
# =========================

st.subheader("📍 Real-Time Taxi Demand")


layer = pdk.Layer(
    "GeoJsonLayer",
    data=zones,
    get_fill_color=[255, 100, 50, 180],
    get_line_color=[255, 255, 255, 180],
    line_width_min_pixels=1,
    pickable=True,
    auto_highlight=True
)


view_state = pdk.ViewState(
    latitude=40.73,
    longitude=-73.95,
    zoom=9.5,
    pitch=0
)


deck = pdk.Deck(
    layers=[layer],
    initial_view_state=view_state,
    tooltip={
        "html": """
        <b>Zone:</b> {zone}<br/>
        <b>Borough:</b> {borough}<br/>
        <b>Location ID:</b> {LocationID}<br/>
        <b>Demand:</b> {demand}
        """,
        "style": {
            "backgroundColor": "steelblue",
            "color": "white"
        }
    }
)


st.pydeck_chart(deck)


# =========================
# Demand Table
# =========================

st.subheader("📊 Live Demand by Zone")


table_data = []


for feature in zones["features"]:

    properties = feature["properties"]

    table_data.append({
        "LocationID": properties["LocationID"],
        "zone": properties["zone"],
        "borough": properties["borough"],
        "demand": properties["demand"]
    })


table = pd.DataFrame(table_data)


table = table.sort_values(
    "demand",
    ascending=False
)


st.dataframe(
    table.head(20),
    use_container_width=True
)


# =========================
# Auto Refresh
# =========================

time.sleep(5)

st.experimental_rerun()
