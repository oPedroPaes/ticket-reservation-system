# Exceções específicas das regras de domínio de ingressos.

class TicketNotFoundError(Exception):
    pass


class ValidationCodeCollisionError(Exception):
    """Colisao da constraint de unicidade do codigo de validacao."""
