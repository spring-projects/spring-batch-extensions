package org.springframework.batch.extensions.bigquery.emulator.writer.loadjob.json;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.WriteChannelConfiguration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.batch.extensions.bigquery.common.NameUtils;
import org.springframework.batch.extensions.bigquery.common.PersonDto;
import org.springframework.batch.extensions.bigquery.common.ResultVerifier;
import org.springframework.batch.extensions.bigquery.common.TestConstants;
import org.springframework.batch.extensions.bigquery.emulator.base.EmulatorBaseTest;
import org.springframework.batch.extensions.bigquery.writer.loadjob.json.BigQueryLoadJobJsonItemWriter;
import org.springframework.batch.extensions.bigquery.writer.loadjob.json.builder.BigQueryLoadJobJsonItemWriterBuilder;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.json.JacksonJsonObjectMarshaller;

import java.util.stream.Stream;

class EmulatorBigQueryLoadJobJsonItemWriterTest extends EmulatorBaseTest {

	@ParameterizedTest
	@MethodSource("tables")
	void testWrite(String table, boolean autodetect) throws Exception {
		TableId tableId = TableId.of(TestConstants.DATASET, table);
		Chunk<PersonDto> expectedChunk = Chunk
			.of(new PersonDto(TestConstants.PERSON_3_NAME, TestConstants.PERSON_3_AGE));

		WriteChannelConfiguration channelConfig = WriteChannelConfiguration.newBuilder(tableId)
			.setFormatOptions(FormatOptions.json())
			.setSchema(autodetect ? null : PersonDto.getBigQuerySchema())
			.setAutodetect(autodetect)
			.build();

		BigQueryLoadJobJsonItemWriter<PersonDto> writer = new BigQueryLoadJobJsonItemWriterBuilder<PersonDto>()
			.bigQuery(bigQuery)
			.writeChannelConfig(channelConfig)
			.marshaller(new JacksonJsonObjectMarshaller<>())
			.build();
		writer.afterPropertiesSet();

		writer.write(expectedChunk);

		ResultVerifier.verifyJavaRecordTableResult(expectedChunk,
				bigQuery.listTableData(tableId, BigQuery.TableDataListOption.pageSize(5L)));
	}

	private static Stream<Arguments> tables() {
		return Stream.of(Arguments.of(NameUtils.generateTableName(TestConstants.JSON), false),
				Arguments.of(NameUtils.generateTableName(TestConstants.JSON), true));
	}

}
