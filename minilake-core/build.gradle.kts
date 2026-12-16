plugins { id("minilake.coverage-conventions"); `java-library` }
dependencies {
    api(project(":minilake-storage"))
    implementation("com.fasterxml.jackson.core:jackson-databind:VERSION")
    testImplementation(project(":minilake-parquet"))   // the real data files; core's own code never sees Parquet
    testImplementation("org.duckdb:duckdb_jdbc:2.0.1.0")

}
