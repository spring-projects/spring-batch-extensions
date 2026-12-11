package org.springframework.batch.extensions.bigquery.emulator.reader;

import com.google.cloud.bigquery.InsertAllRequest;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.batch.extensions.bigquery.common.NameUtils;
import org.springframework.batch.extensions.bigquery.common.PersonDto;
import org.springframework.batch.extensions.bigquery.common.TestConstants;
import org.springframework.batch.extensions.bigquery.emulator.base.EmulatorBaseTest;
import org.springframework.batch.extensions.bigquery.reader.BigQueryQueryItemReader;
import org.springframework.batch.extensions.bigquery.reader.builder.BigQueryQueryItemReaderBuilder;

import java.util.List;
import java.util.Map;

class EmulatorBigQueryItemReaderTest extends EmulatorBaseTest {

	private static String QUERY;

	@BeforeAll
	static void setupClass() {
		String tableName = NameUtils.generateTableName(TestConstants.CSV);
		QUERY = String.format("select p.name, p.age from %s.%s p order by p.name desc limit 2", TestConstants.DATASET,
				tableName);
		prepareData(tableName);
	}

	@Test
	void testBatchReader() throws Exception {
		QueryJobConfiguration jobConfiguration = QueryJobConfiguration.newBuilder(QUERY)
			.setPriority(QueryJobConfiguration.Priority.BATCH)
			.build();

		BigQueryQueryItemReader<PersonDto> reader = new BigQueryQueryItemReaderBuilder<PersonDto>().bigQuery(bigQuery)
			.rowMapper(TestConstants.PERSON_MAPPER)
			.jobConfiguration(jobConfiguration)
			.build();

		reader.afterPropertiesSet();

		verifyResult(reader);
	}

	@Test
	void testInteractiveReader() throws Exception {
		QueryJobConfiguration jobConfiguration = QueryJobConfiguration.newBuilder(QUERY)
			.setPriority(QueryJobConfiguration.Priority.INTERACTIVE)
			.build();

		BigQueryQueryItemReader<PersonDto> reader = new BigQueryQueryItemReaderBuilder<PersonDto>().bigQuery(bigQuery)
			.rowMapper(TestConstants.PERSON_MAPPER)
			.jobConfiguration(jobConfiguration)
			.build();

		reader.afterPropertiesSet();

		verifyResult(reader);
	}

	private void verifyResult(BigQueryQueryItemReader<PersonDto> reader) throws Exception {
		PersonDto actual1 = reader.read();
		Assertions.assertEquals(TestConstants.PERSON_1_NAME, actual1.name());
		Assertions.assertEquals(TestConstants.PERSON_1_AGE, actual1.age());

		PersonDto actual2 = reader.read();
		Assertions.assertEquals(TestConstants.PERSON_2_NAME, actual2.name());
		Assertions.assertEquals(TestConstants.PERSON_2_AGE, actual2.age());
	}

	private static void prepareData(String tableName) {
		List<InsertAllRequest.RowToInsert> rows = TestConstants.JAVA_RECORD_CHUNK.getItems()
			.stream()
			.map(pd -> InsertAllRequest.RowToInsert
				.of(Map.of(TestConstants.NAME, pd.name(), TestConstants.AGE, pd.age())))
			.toList();
		bigQuery.create(TableInfo.of(TableId.of(TestConstants.DATASET, tableName),
				StandardTableDefinition.of(PersonDto.getBigQuerySchema())))
			.insert(rows);
	}

}
