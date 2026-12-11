package org.springframework.batch.extensions.bigquery.emulator.writer.loadjob.csv;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.WriteChannelConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.batch.extensions.bigquery.common.NameUtils;
import org.springframework.batch.extensions.bigquery.common.PersonDto;
import org.springframework.batch.extensions.bigquery.common.ResultVerifier;
import org.springframework.batch.extensions.bigquery.common.TestConstants;
import org.springframework.batch.extensions.bigquery.emulator.base.EmulatorBaseTest;
import org.springframework.batch.extensions.bigquery.writer.loadjob.csv.BigQueryLoadJobCsvItemWriter;
import org.springframework.batch.extensions.bigquery.writer.loadjob.csv.builder.BigQueryCsvItemWriterBuilder;
import org.springframework.batch.infrastructure.item.Chunk;

class EmulatorBigQueryLoadJobCsvItemWriterTest extends EmulatorBaseTest {

	@Test
	void testWrite() throws Exception {
		TableId tableId = TableId.of(TestConstants.DATASET, NameUtils.generateTableName(TestConstants.CSV));
		Chunk<PersonDto> expectedChunk = Chunk
			.of(new PersonDto(TestConstants.PERSON_3_NAME, TestConstants.PERSON_3_AGE));

		WriteChannelConfiguration channelConfig = WriteChannelConfiguration.newBuilder(tableId)
			.setFormatOptions(FormatOptions.csv())
			.setSchema(PersonDto.getBigQuerySchema())
			.build();

		BigQueryLoadJobCsvItemWriter<PersonDto> writer = new BigQueryCsvItemWriterBuilder<PersonDto>()
			.bigQuery(bigQuery)
			.writeChannelConfig(channelConfig)
			.build();
		writer.afterPropertiesSet();

		writer.write(expectedChunk);

		ResultVerifier.verifyJavaRecordTableResult(expectedChunk,
				bigQuery.listTableData(tableId, BigQuery.TableDataListOption.pageSize(5L)));
	}

}
