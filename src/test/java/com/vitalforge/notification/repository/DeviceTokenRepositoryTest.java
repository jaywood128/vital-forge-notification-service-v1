package com.vitalforge.notification.repository;

import com.vitalforge.notification.model.DeviceToken;
import com.vitalforge.notification.model.Platform;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ActiveProfiles("test")
class DeviceTokenRepositoryTest {

    @Autowired
    private DeviceTokenRepository repository;

    @Test
    void findByUserId_ExistingUser_ReturnsToken() {
        DeviceToken token = new DeviceToken(123L, "test-fcm-token", Platform.IOS);
        repository.save(token);

        Optional<DeviceToken> found = repository.findByUserId(123L);

        assertThat(found).isPresent();
        assertThat(found.get().getFcmToken()).isEqualTo("test-fcm-token");
    }

    @Test
    void findByUserId_NonExistentUser_ReturnsEmpty() {
        Optional<DeviceToken> found = repository.findByUserId(999L);
        assertThat(found).isEmpty();
    }

    @Test
    void existsByFcmToken_ExistingToken_ReturnsTrue() {
        repository.save(new DeviceToken(123L, "existing-token", Platform.ANDROID));

        assertThat(repository.existsByFcmToken("existing-token")).isTrue();
        assertThat(repository.existsByFcmToken("missing-token")).isFalse();
    }
}
