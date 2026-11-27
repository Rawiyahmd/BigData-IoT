
-- Query 1: Average temperature by sensor

SELECT
    sensor_id,
    AVG(temperature) AS avg_temperature
FROM sensors
GROUP BY sensor_id
ORDER BY sensor_id;



-- Query 2: Average temperature by location

SELECT
    location,
    AVG(temperature) AS avg_temperature
FROM sensors
GROUP BY location
ORDER BY location;

-- Query 3: High-temperature measurements

SELECT *
FROM sensors
WHERE temperature > 35
ORDER BY temperature DESC;