"""Classificacao das falhas de mensageria."""


class MessagingError(Exception):
    """Erro base da infraestrutura de mensageria."""


class PublicationError(MessagingError):
    """Publicacao sem confirmacao positiva conhecida."""


class PermanentMessageError(MessagingError):
    """Mensagem invalida ou permanentemente incompatível."""


class TransientMessageError(MessagingError):
    """Falha potencialmente recuperavel pelo retry."""
