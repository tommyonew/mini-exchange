package dev.miniexchange;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideOutsideOfPackages;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import java.time.Clock;
import java.util.Date;
import java.util.Set;
import java.util.random.RandomGenerator;
import lombok.Generated;
import org.junit.jupiter.api.Test;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** The layer rules of section 2.2. A rule allows an empty layer only until a later slice fills it. */
class ArchitectureTest {

    private static final String DOMAIN = "dev.miniexchange.domain..";
    private static final String ORDER = "dev.miniexchange.domain.order..";
    private static final String LEDGER = "dev.miniexchange.domain.ledger..";
    private static final String MATCHING = "dev.miniexchange.domain.matching..";
    private static final String APPLICATION = "dev.miniexchange.application..";
    private static final String SERVICES = "dev.miniexchange.application.service..";
    private static final String ADAPTERS = "dev.miniexchange.adapter..";

    private static final Set<String> CLOCK_AND_RANDOM_METHODS = Set.of(
            "java.lang.System.currentTimeMillis", "java.lang.System.nanoTime", "java.util.Calendar.getInstance",
            "java.time.Clock.system", "java.time.Clock.systemUTC", "java.time.Clock.systemDefaultZone",
            "java.time.Clock.tickMillis", "java.time.Clock.tickSeconds", "java.time.Clock.tickMinutes",
            "java.time.InstantSource.system", "java.lang.Math.random", "java.lang.StrictMath.random",
            "java.util.UUID.randomUUID", "java.util.Collections.shuffle");

    /** Transactional has a propagation and an isolation. Lombok marks the constructors that it writes. */
    private static final Class<?>[] COME_WITH_ALLOWED_ANNOTATIONS = {
        Propagation.class, Isolation.class, Generated.class};

    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("dev.miniexchange");

    @Test
    void should_keep_domain_free_of_frameworks() {
        classes().that().resideInAPackage(DOMAIN)
                .should().onlyDependOnClassesThat().resideInAnyPackage("java..", DOMAIN)
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    @Test
    void should_keep_order_and_ledger_unaware_of_later_domain_packages() {
        noClasses().that().resideInAPackage(ORDER)
                .should().dependOnClassesThat(resideInAPackage(DOMAIN).and(resideOutsideOfPackages(ORDER)))
                .allowEmptyShould(true)
                .check(CLASSES);
        noClasses().that().resideInAPackage(LEDGER)
                .should().dependOnClassesThat(resideInAPackage(DOMAIN).and(resideOutsideOfPackages(ORDER, LEDGER)))
                .allowEmptyShould(true)
                .check(CLASSES);
        noClasses().that().resideInAPackage(MATCHING)
                .should().dependOnClassesThat(
                        resideInAPackage(DOMAIN).and(resideOutsideOfPackages(ORDER, LEDGER, MATCHING)))
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    @Test
    void should_have_no_circles_between_domain_packages() {
        slices().matching("dev.miniexchange.domain.(*)..")
                .should().beFreeOfCycles()
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    @Test
    void should_keep_application_free_of_adapters_and_frameworks() {
        classes().that().resideInAPackage(APPLICATION)
                .should().onlyDependOnClassesThat(
                        resideInAnyPackage("java..", DOMAIN, APPLICATION, "org.slf4j")
                                .or(belongToAnyOf(Service.class, Component.class, Transactional.class))
                                .or(belongToAnyOf(COME_WITH_ALLOWED_ANNOTATIONS)))
                .check(CLASSES);
    }

    @Test
    void should_keep_adapters_apart() {
        slices().matching("dev.miniexchange.adapter.(*).(*)..")
                .should().notDependOnEachOther()
                .allowEmptyShould(true)
                .check(CLASSES);
        noClasses().that().resideInAPackage("dev.miniexchange.adapter.common..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "dev.miniexchange.adapter.in..", "dev.miniexchange.adapter.out..")
                .allowEmptyShould(true)
                .check(CLASSES);
        noClasses().that().resideInAPackage(ADAPTERS)
                .should().dependOnClassesThat(resideInAPackage("dev.miniexchange..").and(
                        resideOutsideOfPackages("dev.miniexchange.api..", DOMAIN, APPLICATION, ADAPTERS)))
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    @Test
    void should_forbid_clock_and_random_in_domain_and_application() {
        noClasses().that().resideInAnyPackage(DOMAIN, APPLICATION)
                .should().accessTargetWhere(describe("reads the system clock or makes a random value",
                        ArchitectureTest::isClockOrRandom))
                .orShould().dependOnClassesThat(assignableTo(RandomGenerator.class))
                .check(CLASSES);
    }

    @Test
    void should_allow_transactional_only_in_services() {
        noClasses().that().resideOutsideOfPackage(SERVICES)
                .should().dependOnClassesThat().haveSimpleName("Transactional")
                .check(CLASSES);
    }

    private static boolean isClockOrRandom(JavaAccess<?> access) {
        String owner = access.getTargetOwner().getName();
        if (CLOCK_AND_RANDOM_METHODS.contains(owner + "." + access.getName())) {
            return true;
        }
        if (!(access.getTarget() instanceof CodeUnitAccessTarget target)) {
            return false;
        }
        boolean readsNow = owner.startsWith("java.time.") && target.getName().equals("now")
                && target.getRawParameterTypes().stream().noneMatch(type -> type.isEquivalentTo(Clock.class));
        boolean makesDateOfNow = target.getOwner().isEquivalentTo(Date.class)
                && target.getName().equals("<init>") && target.getRawParameterTypes().isEmpty();
        return readsNow || makesDateOfNow;
    }
}
