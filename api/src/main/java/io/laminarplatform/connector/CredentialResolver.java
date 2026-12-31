package io.laminarplatform.connector;

public interface CredentialResolver<C> {

    C resolve(String credentialRef);
}
