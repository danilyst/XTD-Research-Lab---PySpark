CREATE TABLE gold_carbon_intensity (

    regionid           INTEGER,
    date_recorded      DATE,
    shortname          VARCHAR(100),
    dno                VARCHAR(100),
    intensity_avg      DECIMAL(10,2),
    index_mode         VARCHAR(50),
    fuel_biomass       DECIMAL(10,2),
    fuel_coal          DECIMAL(10,2),
    fuel_gas           DECIMAL(10,2),
    fuel_hydro         DECIMAL(10,2),
    fuel_imports       DECIMAL(10,2),
    fuel_nuclear       DECIMAL(10,2),
    fuel_other         DECIMAL(10,2),
    fuel_solar         DECIMAL(10,2),
    fuel_wind          DECIMAL(10,2),

    PRIMARY KEY (regionid, date_recorded)

);