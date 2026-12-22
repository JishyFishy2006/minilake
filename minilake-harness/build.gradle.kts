plugins { id("minilake.java-conventions"); `java-library`; application }

application { mainClass = "minilake.harness.Main" }

dependencies {
    implementation(project(":minilake-core"))
    implementation(project(":minilake-parquet"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.23.1")
}
