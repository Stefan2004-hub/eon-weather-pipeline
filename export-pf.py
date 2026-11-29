import pandas as pd

df = pd.read_parquet(
    "/home/dstefan/Documents/work/tools/eon-weather/eon-weather-pipeline/data/silver/source=open_meteo/dataset=forecast/location=iasi/cbaf4647547e4f0d8684dadbc0549722.parquet"
)
print(df.head())

# Optional: convert to CSV to open in LibreOffice Calc
df.to_csv("output.csv", index=False)
