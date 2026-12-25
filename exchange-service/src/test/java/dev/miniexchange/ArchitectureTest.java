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
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import java.time.Clock;
import java.util.Calendar;
import java.util.Date;
import java.util.Set;
import java.util.random.RandomGenerator;
import lombok.Generated;
import org.hibernate.SharedSessionContract;
import org.junit.jupiter.api.Test;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.repository.Repository;
import org.springframework.jdbc.core.simple.SimpleJdbcInsertOperations;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** The layer rules of sections 2.2 and 2.6. A rule allows an empty layer only until a later slice fills it. */
class ArchitectureTest {

    private static final String DOMAIN = "dev.miniexchange.domain..";
    private static final String ORDER = "dev.miniexchange.domain.order..";
    private static final String LEDGER = "dev.miniexchange.domain.ledger..";
    private static final String MATCHING = "dev.miniexchange.domain.matching..";
    private static final String APPLICATION = "dev.miniexchange.application..";
    private static final String SERVICES = "dev.miniexchange.application.service..";
    private static final String ADAPTERS = "dev.miniexchange.adapter..";
    private static final String COMMON = "dev.miniexchange.adapter.common..";
    private static final String WEB = "dev.miniexchange.adapter.in.web";

    private static final Set<String> CLOCK_AND_RANDOM_METHODS = Set.of(
            "java.lang.System.currentTimeMillis", "java.lang.System.nanoTime",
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
        noClasses().that().resideInAPackage(ADAPTERS)
                .should(callAnotherAdapter())
                .allowEmptyShould(true)
                .check(CLASSES);
        noClasses().that().resideInAPackage(ADAPTERS)
                .should().dependOnClassesThat(resideInAPackage("dev.miniexchange..").and(
                        resideOutsideOfPackages("dev.miniexchange.api..", DOMAIN, APPLICATION, ADAPTERS)))
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    @Test
    void should_put_every_adapter_class_in_a_package_of_section_2_1() {
        classes().that().resideInAPackage(ADAPTERS)
                .should().resideInAnyPackage(COMMON,
                        "dev.miniexchange.adapter.in.web..", "dev.miniexchange.adapter.in.event..",
                        "dev.miniexchange.adapter.in.schedule..", "dev.miniexchange.adapter.out.persistence..",
                        "dev.miniexchange.adapter.out.event..")
                .allowEmptyShould(true)
                .check(CLASSES);
    }

    /** Section 2.6: every write is SQL written by hand. Only then SqlRulesTest can see who writes the ledger. */
    @Test
    void should_use_jpa_only_for_reads() {
        noClasses()
                .should().dependOnClassesThat(belongToAnyOf(Modifying.class)
                        .or(assignableTo(EntityManager.class)).or(assignableTo(EntityManagerFactory.class))
                        .or(assignableTo(SharedSessionContract.class))
                        .or(assignableTo(SimpleJdbcInsertOperations.class)))
                .orShould().accessTargetWhere(describe("writes through a Spring Data repository",
                        ArchitectureTest::isRepositoryWrite))
                .orShould().setFieldWhere(describe("changes an entity after its constructor",
                        ArchitectureTest::isEntityChange))
                .check(CLASSES);
    }

    @Test
    void should_forbid_clock_and_random_in_domain_and_application() {
        noClasses().that().resideInAnyPackage(DOMAIN, APPLICATION)
                .should().accessTargetWhere(describe("reads the system clock or makes a random value",
                        ArchitectureTest::isClockOrRandom))
                .orShould().dependOnClassesThat(assignableTo(RandomGenerator.class)
                        .or(assignableTo(Date.class)).or(assignableTo(Calendar.class)))
                .check(CLASSES);
    }

    @Test
    void should_allow_transactional_only_in_services() {
        noClasses().that().resideOutsideOfPackage(SERVICES)
                .should().dependOnClassesThat().haveSimpleName("Transactional")
                .check(CLASSES);
    }

    /** Clock is the only parameter that makes now() and dateNow() safe. */
    private static boolean isClockOrRandom(JavaAccess<?> access) {
        String owner = access.getTargetOwner().getName();
        if (CLOCK_AND_RANDOM_METHODS.contains(owner + "." + access.getName())) {
            return true;
        }
        return owner.startsWith("java.time.") && Set.of("now", "dateNow").contains(access.getName())
                && access.getTarget() instanceof CodeUnitAccessTarget target
                && target.getRawParameterTypes().stream().noneMatch(type -> type.isEquivalentTo(Clock.class));
    }

    private static boolean isRepositoryWrite(JavaAccess<?> access) {
        return access.getTargetOwner().isAssignableTo(Repository.class)
                && access.getName().matches("(save|delete|remove).*");
    }

    /** Hibernate writes a changed entity at the commit, even without a call of save. */
    private static boolean isEntityChange(JavaFieldAccess access) {
        return access.getTargetOwner().isAnnotatedWith(Entity.class) && access.getOrigin() instanceof JavaMethod;
    }

    private static ArchCondition<JavaClass> callAnotherAdapter() {
        return new ArchCondition<>("call another adapter") {
            @Override
            public void check(JavaClass caller, ConditionEvents events) {
                caller.getDirectDependenciesFromSelf().stream()
                        .filter(call -> isAnotherAdapter(caller, call.getTargetClass().getBaseComponentType()))
                        .forEach(call -> events.add(SimpleConditionEvent.satisfied(caller, call.getDescription())));
            }
        };
    }

    private static boolean isAnotherAdapter(JavaClass caller, JavaClass target) {
        boolean sharedWebMapper = target.getPackageName().equals(WEB) && caller.getPackageName().equals(WEB)
                && target.getSimpleName().endsWith("Mapper");
        return resideInAPackage(ADAPTERS).and(resideOutsideOfPackages(COMMON)).test(target)
                && !sharedWebMapper
                && !adapterOf(caller).equals(adapterOf(target));
    }

    /**
     * Every class is an adapter of its own, with its nested classes. Only a JPA adapter has parts (section 2.6):
     * SpringDataOrderRepository, OrderEntity, its key and OrderPersistenceMapper belong to OrderJpaRepository.
     */
    private static String adapterOf(JavaClass type) {
        return type.getName().replaceFirst("\\$.*", "")
                .replaceFirst("\\.SpringData(\\w+)Repository$", ".$1JpaRepository")
                .replaceFirst("(Entity|EntityId|Id|PersistenceMapper|PersistenceMapperImpl)$", "JpaRepository");
    }
}
