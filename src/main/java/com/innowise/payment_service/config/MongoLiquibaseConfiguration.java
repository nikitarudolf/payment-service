package com.innowise.payment_service.config;

import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.boot.autoconfigure.mongo.MongoConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class MongoLiquibaseConfiguration {

    @Bean
    InitializingBean migrateMongoDatabase(MongoConnectionDetails connectionDetails) {
        return () -> {
            String uri = connectionDetails.getConnectionString().getConnectionString();
            try (ClassLoaderResourceAccessor resources = new ClassLoaderResourceAccessor();
                 Liquibase liquibase = new Liquibase(
                         "db/changelog/db.changelog-master.xml",
                         resources,
                         DatabaseFactory.getInstance().openDatabase(uri, null, null, null, resources))) {
                liquibase.update(new Contexts(), new LabelExpression());
            }
        };
    }
}
