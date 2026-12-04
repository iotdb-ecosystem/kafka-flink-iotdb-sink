package org.iotdb.kafka.flink;

import org.junit.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

public class SqlPlannerTest {
    @Test
    public void plansStableTreePathsAndTypedValues() {
        SqlPlanner.RecordPlan plan = SqlPlanner.plan(sample());

        assertEquals("telemetry", plan.getDatabase());
        assertEquals("root.telemetry.events.area_shanghai.block_D", plan.getDevice());
        assertEquals("CREATE DATABASE root.telemetry", plan.createDatabaseSql());
        assertEquals("CREATE TIMESERIES " + plan.getDevice()
                + ".value_x002E_temp WITH DATATYPE=DOUBLE, ENCODING=GORILLA",
                plan.createTimeseriesSql(plan.getMeasurements().get(0)));
        assertEquals("INSERT INTO " + plan.getDevice()
                + "(timestamp,value_x002E_temp,label) VALUES (1712725213155,12.5,'line\\'1')", plan.insertSql());
    }

    @Test
    public void rejectsInvalidTopicsAndValues() {
        EventRecord invalidTopic = sample();
        invalidTopic.setTopic("other_telemetry_events");
        assertThrows(IllegalArgumentException.class, () -> SqlPlanner.plan(invalidTopic));

        EventRecord invalidValue = sample();
        invalidValue.getMeasurements().get(0).setValue("NaN");
        assertThrows(IllegalArgumentException.class, () -> SqlPlanner.plan(invalidValue));
    }

    @Test
    public void encodesPathNodesWithoutIdentifierInjection() {
        assertEquals("n_9_x002E_drop_x0020_space", SqlPlanner.encodeNode("9.drop space"));
        assertEquals("_x005F_x002E_x005F_", SqlPlanner.encodeNode("_x002E_"));
    }

    @Test
    public void rejectsDuplicateMeasurementsAndMissingDimensions() {
        EventRecord duplicate = sample();
        duplicate.setMeasurements(Arrays.asList(new Measurement("x", "INT32", "1"),
                new Measurement("x", "INT32", "2")));
        assertThrows(IllegalArgumentException.class, () -> SqlPlanner.plan(duplicate));

        EventRecord missingDimensions = sample();
        missingDimensions.setDimensions(new LinkedHashMap<>());
        assertThrows(IllegalArgumentException.class, () -> SqlPlanner.plan(missingDimensions));
    }

    @Test
    public void plansTableColumnsAndTypedTabletValues() {
        TableSqlPlanner.RecordPlan plan = TableSqlPlanner.plan(sample());
        com.fasterxml.jackson.databind.node.ObjectNode request = plan.tabletRequest();

        assertEquals("telemetry", plan.getDatabase());
        assertEquals("events", plan.getTable());
        assertEquals("[\"area\",\"block\",\"label\",\"value_x002E_temp\"]",
                request.get("column_names").toString());
        assertEquals("[\"TAG\",\"TAG\",\"FIELD\",\"FIELD\"]",
                request.get("column_categories").toString());
        assertEquals("[\"STRING\",\"STRING\",\"STRING\",\"DOUBLE\"]",
                request.get("data_types").toString());
        assertEquals("[[\"shanghai\",\"D\",\"line'1\",12.5]]", request.get("values").toString());
        assertFalse(TableSqlPlanner.createTableSql(plan).contains("TIME"));
    }

    private static EventRecord sample() {
        Map<String, String> dimensions = new LinkedHashMap<>();
        dimensions.put("block", "D");
        dimensions.put("area", "shanghai");
        return new EventRecord("sink_telemetry_events", 1712725213155L, dimensions, Arrays.asList(
                new Measurement("value.temp", "DOUBLE", "12.50"),
                new Measurement("label", "TEXT", "line'1")));
    }
}
