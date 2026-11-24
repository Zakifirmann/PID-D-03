CREATE DATABASE IF NOT EXISTS greenhouse_master
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE greenhouse_master;

CREATE TABLE IF NOT EXISTS crops (
    crop_code VARCHAR(32) PRIMARY KEY,
    crop_name VARCHAR(100) NOT NULL,
    ph_min DECIMAL(4, 2) NOT NULL,
    ph_max DECIMAL(4, 2) NOT NULL,
    ec_min DECIMAL(5, 2) NOT NULL,
    ec_max DECIMAL(5, 2) NOT NULL,
    water_temp_min DECIMAL(5, 2) NOT NULL,
    water_temp_max DECIMAL(5, 2) NOT NULL,
    air_temp_min DECIMAL(5, 2) NOT NULL,
    air_temp_max DECIMAL(5, 2) NOT NULL,
    humidity_min DECIMAL(5, 2) NOT NULL,
    humidity_max DECIMAL(5, 2) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_crops_ph CHECK (ph_min < ph_max),
    CONSTRAINT chk_crops_ec CHECK (ec_min < ec_max),
    CONSTRAINT chk_crops_water_temp CHECK (water_temp_min < water_temp_max),
    CONSTRAINT chk_crops_air_temp CHECK (air_temp_min >= 18.00 AND air_temp_max <= 30.00 AND air_temp_min < air_temp_max),
    CONSTRAINT chk_crops_humidity CHECK (humidity_min >= 50.00 AND humidity_max <= 80.00 AND humidity_min < humidity_max)
);

CREATE TABLE IF NOT EXISTS zones (
    zone_id VARCHAR(16) PRIMARY KEY,
    zone_name VARCHAR(100) NOT NULL,
    crop_code VARCHAR(32) NOT NULL,
    reservoir_capacity_l DECIMAL(7, 2) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_zones_crop FOREIGN KEY (crop_code) REFERENCES crops (crop_code)
);

CREATE TABLE IF NOT EXISTS devices (
    device_id VARCHAR(32) PRIMARY KEY,
    device_type ENUM('nutrient', 'climate', 'pump') NOT NULL,
    zone_id VARCHAR(16) NOT NULL,
    installed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT fk_devices_zone FOREIGN KEY (zone_id) REFERENCES zones (zone_id)
);

INSERT INTO crops (
    crop_code, crop_name,
    ph_min, ph_max, ec_min, ec_max,
    water_temp_min, water_temp_max,
    air_temp_min, air_temp_max,
    humidity_min, humidity_max
) VALUES
    ('LETTUCE', 'Selada (Lettuce)', 5.50, 6.50, 1.20, 1.80, 18.00, 24.00, 18.00, 26.00, 55.00, 75.00),
    ('BOK_CHOY', 'Pakcoy (Bok Choy)', 6.00, 7.00, 1.50, 2.20, 18.00, 25.00, 20.00, 28.00, 55.00, 80.00),
    ('WATER_SPINACH', 'Kangkung (Water Spinach)', 5.50, 6.50, 1.40, 2.00, 20.00, 26.00, 22.00, 30.00, 60.00, 80.00),
    ('CHERRY_TOMATO', 'Tomat Ceri (Cherry Tomato)', 5.80, 6.50, 2.00, 2.40, 19.00, 25.00, 20.00, 29.00, 50.00, 75.00)
ON DUPLICATE KEY UPDATE
    crop_name = VALUES(crop_name),
    ph_min = VALUES(ph_min),
    ph_max = VALUES(ph_max),
    ec_min = VALUES(ec_min),
    ec_max = VALUES(ec_max),
    water_temp_min = VALUES(water_temp_min),
    water_temp_max = VALUES(water_temp_max),
    air_temp_min = VALUES(air_temp_min),
    air_temp_max = VALUES(air_temp_max),
    humidity_min = VALUES(humidity_min),
    humidity_max = VALUES(humidity_max);

INSERT INTO zones (zone_id, zone_name, crop_code, reservoir_capacity_l) VALUES
    ('BED-01', 'Hydroponic Bed 01 - Selada', 'LETTUCE', 250.00),
    ('BED-02', 'Hydroponic Bed 02 - Pakcoy', 'BOK_CHOY', 250.00),
    ('BED-03', 'Hydroponic Bed 03 - Kangkung', 'WATER_SPINACH', 300.00),
    ('BED-04', 'Hydroponic Bed 04 - Tomat Ceri', 'CHERRY_TOMATO', 350.00)
ON DUPLICATE KEY UPDATE
    zone_name = VALUES(zone_name),
    crop_code = VALUES(crop_code),
    reservoir_capacity_l = VALUES(reservoir_capacity_l);

INSERT INTO devices (device_id, device_type, zone_id, is_active) VALUES
    ('BED-01-NUT-1', 'nutrient', 'BED-01', TRUE),
    ('BED-01-NUT-2', 'nutrient', 'BED-01', TRUE),
    ('BED-01-CLM-1', 'climate', 'BED-01', TRUE),
    ('BED-01-CLM-2', 'climate', 'BED-01', TRUE),
    ('BED-01-PUMP-1', 'pump', 'BED-01', TRUE),

    ('BED-02-NUT-1', 'nutrient', 'BED-02', TRUE),
    ('BED-02-NUT-2', 'nutrient', 'BED-02', TRUE),
    ('BED-02-CLM-1', 'climate', 'BED-02', TRUE),
    ('BED-02-CLM-2', 'climate', 'BED-02', TRUE),
    ('BED-02-PUMP-1', 'pump', 'BED-02', TRUE),

    ('BED-03-NUT-1', 'nutrient', 'BED-03', TRUE),
    ('BED-03-NUT-2', 'nutrient', 'BED-03', TRUE),
    ('BED-03-CLM-1', 'climate', 'BED-03', TRUE),
    ('BED-03-CLM-2', 'climate', 'BED-03', TRUE),
    ('BED-03-PUMP-1', 'pump', 'BED-03', TRUE),

    ('BED-04-NUT-1', 'nutrient', 'BED-04', TRUE),
    ('BED-04-NUT-2', 'nutrient', 'BED-04', TRUE),
    ('BED-04-CLM-1', 'climate', 'BED-04', TRUE),
    ('BED-04-CLM-2', 'climate', 'BED-04', TRUE),
    ('BED-04-PUMP-1', 'pump', 'BED-04', TRUE)
ON DUPLICATE KEY UPDATE
    device_type = VALUES(device_type),
    zone_id = VALUES(zone_id),
    is_active = VALUES(is_active);
