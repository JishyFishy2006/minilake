plugins { id("minilake.coverage-conventions"); `java-library` }
dependencies {
    api(project(":minilake-storage"))
    testImplementation("org.duckdb:duckdb_jdbc:2.0.1.0")
}
