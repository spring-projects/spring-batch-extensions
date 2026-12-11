package org.springframework.batch.extensions.bigquery.emulator.base;

import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteSettings;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.batch.extensions.bigquery.common.TestConstants;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.lifecycle.Startables;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Testcontainers
@Execution(value = ExecutionMode.SAME_THREAD)
public abstract class EmulatorBaseTest {

	/** HTTP and GRPC ports are on the same port */
	private static final int PORT = 4588;

	private static final Network NETWORK = Network.newNetwork();

	private static final GenericContainer<?> DUCK_DB = new GenericContainer<>("floci/floci-duck:0.4.3")
		.withNetworkAliases("duck-db")
		.withNetwork(NETWORK);

	private static final GenericContainer<?> CONTAINER = new GenericContainer<>("floci/floci-gcp:0.14.0")
		.withFileSystemBind("/var/run/docker.sock", "/var/run/docker.sock", BindMode.READ_ONLY)
		.withEnv("FLOCI_GCP_DEFAULT_PROJECT_ID", TestConstants.PROJECT)
		.withEnv("FLOCI_GCP_SERVICES_BIGQUERY_DUCK_URL", "http://duck-db:3000")
		.dependsOn(DUCK_DB)
		.withNetwork(NETWORK)
		.withExposedPorts(PORT);

	protected static BigQuery bigQuery;

	protected static BigQueryWriteClient bigQueryWriteClient;

	static {
		try {
			Startables.deepStart(DUCK_DB, CONTAINER).get(10L, TimeUnit.SECONDS);

			Integer mappedPort = CONTAINER.getMappedPort(PORT);

			bigQuery = BigQueryOptions.newBuilder()
				.setProjectId(TestConstants.PROJECT)
				.setCredentials(NoCredentials.getInstance())
				.setHost("http://" + CONTAINER.getHost() + ":" + mappedPort)
				.build()
				.getService();
			bigQuery.create(DatasetInfo.of(TestConstants.DATASET));

			InstantiatingGrpcChannelProvider grpc = BigQueryWriteSettings.defaultGrpcTransportProviderBuilder()
				.setChannelConfigurator(ManagedChannelBuilder::usePlaintext)
				.build();
			BigQueryWriteSettings settings = BigQueryWriteSettings.newBuilder()
				.setCredentialsProvider(NoCredentialsProvider.create())
				.setEndpoint("127.0.0.1:" + mappedPort)
				.setTransportChannelProvider(grpc)
				.build();
			bigQueryWriteClient = BigQueryWriteClient.create(settings);
		}
		catch (InterruptedException | ExecutionException | TimeoutException | IOException e) {
			throw new RuntimeException(e);
		}
	}

}
